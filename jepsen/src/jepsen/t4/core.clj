(ns jepsen.t4.core
  "Entry point for the T4 Jepsen test suite."
  (:require [clojure.tools.logging    :refer [info]]
            [jepsen
             [cli      :as cli]
             [checker  :as checker]
             [control  :as c]
             [generator :as gen]
             [independent :as independent]
             [nemesis  :as nemesis]
             [net      :as net]
             [tests    :as tests]]
            [jepsen.checker.timeline  :as timeline]
            [jepsen.os.debian         :as debian]
            [knossos.model            :as model]
            [jepsen.t4
             [db     :as db]
             [client :as client]
             [append :as append]
             [wr     :as wr]
             [watch  :as watch]
             [set    :as set]]))

;; ── Nemeses ───────────────────────────────────────────────────────────────────

(def nemeses
  {:none
   {:nemesis  nemesis/noop
    :gen      nil
    :heal     nil}

   ;; Randomly bisects the 5 nodes into a 2/3 split and heals.
   :partition-halves
   {:nemesis  (nemesis/partition-random-halves)
    :gen      (gen/cycle
                [(gen/sleep 10)
                 {:type :info :f :start}
                 (gen/sleep 20)
                 {:type :info :f :stop}])
    :heal     {:type :info :f :stop}}

   ;; Kills and restarts the t4 process on a random node. node-start-stopper
   ;; runs its first fn on :start (the fault) and its second on :stop (heal).
   :kill
   {:nemesis  (nemesis/node-start-stopper
                rand-nth
                (fn start [test node] (db/stop!  test node))
                (fn stop  [test node] (db/start! test node)))
    :gen      (gen/cycle
                [(gen/sleep 15)
                 {:type :info :f :start}
                 (gen/sleep 15)
                 {:type :info :f :stop}])
    :heal     {:type :info :f :stop}}

   ;; Partition a random node away from the object store using iptables, so
   ;; its writes to the store fail while its peers' succeed. Which store that
   ;; is comes from db/store, so the same nemesis covers S3 and GCS; the host
   ;; and port are not interchangeable between them. Requires NET_ADMIN on the
   ;; node containers.
   :partition-s3
   {:nemesis  (let [isolated (atom nil)]
                (reify nemesis/Nemesis
                  (setup! [this _test] this)
                  (invoke! [this test op]
                    (case (:f op)
                      :isolate-s3
                      (let [node (rand-nth (:nodes test))]
                        (reset! isolated node)
                        (info "isolating" node "from" (:name db/store))
                        (c/on-nodes test [node]
                          (fn [_ _]
                            (c/su (c/exec :iptables :-A :OUTPUT
                                          :-d (:host db/store) :-p "tcp"
                                          :--dport (str (:port db/store)) :-j "DROP"))))
                        (assoc op :type :info :value node))

                      :heal-s3
                      (if-let [node @isolated]
                        (do (reset! isolated nil)
                            (info "healing" node "→" (:name db/store))
                            (c/on-nodes test [node]
                              (fn [_ _]
                                (c/su (c/exec :iptables :-D :OUTPUT
                                              :-d (:host db/store) :-p "tcp"
                                              :--dport (str (:port db/store)) :-j "DROP"))))
                            (assoc op :type :info :value node))
                        (assoc op :type :info :value nil))))
                  (teardown! [this test]
                    (when-let [node @isolated]
                      (c/on-nodes test [node]
                        (fn [_ _]
                          (try (c/su (c/exec :iptables :-D :OUTPUT
                                             :-d (:host db/store) :-p "tcp"
                                             :--dport (str (:port db/store)) :-j "DROP"))
                               (catch Exception _)))))
                    this)))
    :gen      (gen/cycle
                [(gen/sleep 10)
                 {:type :info :f :isolate-s3}
                 (gen/sleep 20)
                 {:type :info :f :heal-s3}])
    :heal     {:type :info :f :heal-s3}}

   ;; Freezes the leader with SIGSTOP for 1-5 s, then resumes it. Pauses
   ;; shorter than the takeover wait (1.5 s) must not cost it the lead;
   ;; longer ones let a follower take over, and the old leader wakes up
   ;; believing it still leads, which it must not act on.
   :pause-leader
   {:nemesis  (nemesis/node-start-stopper
                (fn [test nodes] (or (db/leader test) (rand-nth nodes)))
                db/pause!
                db/resume!)
    :gen      (gen/cycle
                [(gen/sleep 10)
                 {:type :info :f :start}
                 (gen/once (fn [] (gen/sleep (+ 1 (rand-int 5)))))
                 {:type :info :f :stop}])
    :heal     {:type :info :f :stop}}

   ;; Cuts the link between the leader and one follower, leaving both able to
   ;; reach the object store and everyone else. The leader must drop the
   ;; follower from the in-sync list and keep leading; the follower must not
   ;; take over from a leader that is alive.
   :partition-leader-link
   {:nemesis  (reify nemesis/Nemesis
                (setup! [this test] (net/heal! (:net test) test) this)
                (invoke! [this test op]
                  (case (:f op)
                    :start (let [l (or (db/leader test) (rand-nth (:nodes test)))
                                 f (rand-nth (remove #{l} (:nodes test)))]
                             (info "cutting the link" l "<->" f)
                             (net/drop-all! test {l #{f}, f #{l}})
                             (assoc op :value [l f]))
                    :stop  (do (net/heal! (:net test) test)
                               (assoc op :value :healed))))
                (teardown! [this test] (net/heal! (:net test) test)))
    :gen      (gen/cycle
                [(gen/sleep 10)
                 {:type :info :f :start}
                 (gen/sleep 20)
                 {:type :info :f :stop}])
    :heal     {:type :info :f :stop}}})

;; ── Workloads ─────────────────────────────────────────────────────────────────

(def ^:private register-ops-per-key
  "Ops each independent register gets. Knossos's search grows with the ops
  whose outcome is unknown, which faults leave pending until the history
  ends: a short history per key bounds them, where one long history over a
  single key could run the checker out of memory."
  20)

(defn register-workload
  "CAS-register workload: verifies linearizability of read/write/cas on a
  series of independent keys, each checked on its own."
  [opts]
  {:client    (client/register-client)
   :checker   (checker/compose
                {:linearizable (independent/checker
                                 (checker/compose
                                   {:linearizable (checker/linearizable
                                                    {:model     (model/cas-register)
                                                     :algorithm :linear})
                                    :timeline     (timeline/html)}))
                 :perf         (checker/perf)})
   ;; Mix of reads (50%), writes (30%), CAS (20%), every client thread on
   ;; the same key until its ops are done.
   :gen       (independent/concurrent-generator
                (:concurrency opts 3)
                (range)
                (fn [_k]
                  (gen/limit register-ops-per-key
                             (gen/mix
                               [(repeat 5 {:type :invoke :f :read  :value nil})
                                (repeat 3 (fn [] {:type :invoke :f :write
                                                  :value (rand-int 10)}))
                                (repeat 2 (fn [] {:type :invoke :f :cas
                                                  :value [(rand-int 10) (rand-int 10)]}))]))))
   ;; The default final read is of a single key; each key's history is
   ;; checked as it ends instead.
   :final-gen nil})

(defn- rand-multi-values
  "Returns a {:a v :b v :c v} map of fresh random small integers — the value
  space the multi-register workload writes and CASes against."
  []
  {:a (rand-int 5) :b (rand-int 5) :c (rand-int 5)})

;; Initial state of the multi-register: every key absent. cas-register's
;; default initial value is nil, which would mismatch the {:a nil :b nil
;; :c nil} map that the client returns before any write — so we seed the
;; model with the absent-everything map explicitly.
(def ^:private multi-register-init
  {:a nil :b nil :c nil})

(defn multi-register-workload
  "Multi-key CAS-register workload: exercises etcd Txn with three keys.

  The whole {:a v :b v :c v} map is treated as one register value; the model
  is knossos.model/cas-register over that map. T4's multi-key Txn writes all
  three keys in a single WAL entry (one revision), so the 3-tuple either
  moves to the new map or stays at the old one — exactly the semantics
  cas-register models. Per-key linearizability is therefore implied: there
  is no schedule in which one key's value moves without the others moving
  to the same revision."
  [_opts]
  {:client  (client/multi-register-client)
   :checker (checker/compose
              {:linearizable (checker/linearizable
                               {:model     (model/cas-register multi-register-init)
                                :algorithm :linear})
               :timeline     (timeline/html)
               :perf         (checker/perf)})
   :gen     (gen/mix
              [(repeat 5 {:type :invoke :f :read :value nil})
               (repeat 3 (fn [] {:type :invoke :f :write
                                 :value (rand-multi-values)}))
               (repeat 2 (fn [] {:type :invoke :f :cas
                                 :value [(rand-multi-values)
                                         (rand-multi-values)]}))])})

(defn- ported
  "Wraps a workload ported from jepsen-io/etcd: adds the timeline and perf
  checkers, and runs at ten times the register workloads' op rate. Elle and
  set-full are not exponential in concurrency the way Knossos is."
  [workload-fn]
  (fn [opts]
    (-> (workload-fn opts)
        (update :checker #(checker/compose {:workload %
                                            :timeline (timeline/html)
                                            :perf     (checker/perf)}))
        (assoc :stagger 0.1))))

(def workloads
  "Workload name → (fn [opts]) returning a map of

    :client     the Jepsen client
    :checker    its checker
    :gen        the main-phase generator
    :final-gen  the recovery-phase client generator; default: one :read per
                client. nil runs none.
    :stagger    mean seconds between ops; default 1.0"
  {:register       register-workload
   :multi-register multi-register-workload
   :append         (ported append/workload)
   :wr             (ported wr/workload)
   :watch          (ported watch/workload)
   :set            (ported set/workload)})

;; ── Test constructor ──────────────────────────────────────────────────────────

(defn t4-test
  [opts]
  (let [workload-name (or (:workload opts) :register)
        workload      ((get workloads workload-name register-workload) opts)
        final-gen     (get workload :final-gen
                           (gen/once {:type :invoke :f :read :value nil}))
        nemesis-name  (or (:nemesis opts) :partition-halves)
        nem           (get nemeses nemesis-name (:partition-halves nemeses))
        time-limit    (or (:time-limit opts) 120)]
    (merge
      tests/noop-test
      {:name      (str "t4 " (name workload-name)
                       " / " (name nemesis-name)
                       (when (= "raft" db/consensus) " / raft"))
       :os        debian/os
       :db        (db/db)
       :client    (:client workload)
       :nemesis   (:nemesis nem)
       :checker   (:checker workload)
       :generator (gen/phases
                    ;; Main test phase: interleave client ops with nemesis faults.
                    (->> (:gen workload)
                         (gen/stagger (:stagger workload 1.0)) ; register: ~1 op/s × 120 s ≈ 120 ops — low concurrency keeps Knossos WGL from OOMing during partitions
                         (gen/nemesis (:gen nem))
                         (gen/time-limit time-limit))
                    ;; Recovery phase: end any fault still in place (the time
                    ;; limit can cut a cycle between its fault and its heal),
                    ;; let the cluster heal, then do a final read (or the
                    ;; workload's own final ops).
                    (gen/nemesis (:heal nem))
                    (gen/log "waiting for recovery")
                    (gen/sleep 15)
                    (gen/clients final-gen))}
      ;; Strip keys we've already resolved so their raw keyword values
      ;; (e.g. :nemesis :partition-halves) don't overwrite the objects above.
      (dissoc opts :nemesis :workload))))

;; ── CLI ───────────────────────────────────────────────────────────────────────

(def cli-opts
  "Extra CLI options beyond Jepsen's defaults."
  [[nil "--workload NAME"
    "Workload to run: register (default) | multi-register | append | wr | watch | set"
    :default :register
    :parse-fn keyword]
   [nil "--nemesis NAME"
    "Nemesis: none | partition-halves | kill | partition-s3 | pause-leader | partition-leader-link (default: partition-halves)"
    :default :partition-halves
    :parse-fn keyword]])

(defn -main
  [& args]
  (cli/run!
    (merge (cli/single-test-cmd {:test-fn   t4-test
                                 :opt-spec  cli-opts})
           (cli/serve-cmd))
    args))
