(ns jepsen.ha.checker
  "Single HA checker derived from the Jepsen history alone: every switchover
  must settle on its candidate's expected topology, and after every fault
  heals the cluster must settle on some valid topology in time."
  (:require [clojure.string :as string]
            [clojure.tools.logging :refer [info]]
            [jepsen.checker :as checker]
            [jepsen.ha.fault :as fault]
            [jepsen.ha.profile :as profile]
            [jepsen.util :as util]))

(defn snapshot-matches-topology?
  "True when every profile node was observed, reachable, and every observer
  (and every member it reports) agrees with the expected topology: same
  leader, same postgres roles, the leader as the only HA leader."
  [{:keys [leader members] :as expected} observations]
  (let [role-ok? (fn [{:keys [node postgres-role ha-role]}]
                   (and (= postgres-role (get-in expected [:nodes node :postgres-role]))
                        (if (= node leader)
                          (= :leader ha-role)
                          (not (contains? #{:leader :unknown} ha-role)))))
        same-nodes? (fn [xs]
                      (and (= (count members) (count xs))
                           (= members (set (map :node xs)))))]
    (and (same-nodes? observations)
         (every? (fn [obs]
                   (and (true? (:reachable? obs))
                        (= leader (:leader obs))
                        (role-ok? obs)
                        (same-nodes? (:members obs))
                        (every? role-ok? (:members obs))))
                 observations))))

(defn- stable-runs
  "[op run] for each observe op: how many consecutive ops up to and including
  it settled on the same non-nil `(settled op)`."
  [settled observes]
  (map vector
       observes
       (map first (rest (reductions (fn [[run previous] op]
                                      (let [s (settled op)]
                                        [(cond (nil? s) 0 (= s previous) (inc run) :else 1) s]))
                                    [0 nil]
                                    observes)))))

(defn- first-stable-op
  "The first op that completes a run of `required` settled ops, or nil."
  [required settled observes]
  (some (fn [[op run]] (when (>= run required) op))
        (stable-runs settled observes)))

(defn- elapsed-ms
  "Milliseconds between the history times FROM and TO (ns); nil without TO."
  [from to]
  (when to (double (util/nanos->ms (- to from)))))

(defn- settled-leader-fn
  "Fn of an :observe op returning the leader whose expected topology the
  snapshot matches, or nil."
  [profile]
  (let [topologies (into {}
                         (keep (fn [{:keys [id]}]
                                 (try [id (profile/expected-topology profile id)]
                                      (catch clojure.lang.ExceptionInfo _ nil))))
                         (:nodes profile))]
    (fn [op]
      (let [observations (get-in op [:value :observations])
            leader (:leader (first observations))]
        (when-let [expected (get topologies leader)]
          (when (snapshot-matches-topology? expected observations)
            leader))))))

(defn- positions
  "[index op] for each op of HISTORY that satisfies PRED."
  [pred history]
  (keep-indexed (fn [i op] (when (pred op) [i op])) history))

(defn- ops-between
  "The ops of INDEXED-OPS ([index op] pairs) whose index is strictly between
  FROM and TO."
  [indexed-ops from to]
  (keep (fn [[i op]] (when (< from i to) op)) indexed-ops))

(defn- fault-spans
  "[from to pattern] for each fault in PARTS (the result of `faults`): history
  times from the fault's nemesis completion until the cluster was settled
  again after the heal (:disturbed-until), and the fault's pattern. A
  switchover that starts after the heal but before the cluster settled is
  still disturbed by the fault."
  [parts]
  (for [{:keys [start disturbed-until pattern]} parts]
    [start disturbed-until (or pattern :unknown)]))

(defn- switchovers
  "One result per logical transition (:index), judged on its final attempt:
  it must complete :ok, settle on the target (a stable run after the command),
  and the snapshots between its invocation and the next :switch invocation (or
  the end of history) must not leave it afterwards: every calm snapshot after
  the settling is on the target, or the window ends in a stable target run.
  CALM is the subset of OBSERVES taken while no fault is applied; only that
  subset must end in a stable target run, because an unreachable node spoils
  the snapshots and the faults' own check covers that time. The timings use all
  of OBSERVES.
  :command-ms is the switchover command's own duration from the completion;
  first-target and stable times count from the command start (the invocation
  when the command never ran) and use only snapshots taken after it.
  The timings belong to the final attempt. :during-faults lists the patterns
  of the faults that disturbed the cluster (in place, or healed but the cluster
  not yet settled again) at any moment between that attempt's command start
  and the stable time (or the completion when the transition never settled);
  empty means the final attempt ran calm, so its timings are comparable with
  other calm runs. :earlier-faults lists the other faults that disturbed it
  between the first attempt's request and the final command, such as the one
  that made an earlier attempt fail."
  [settled-leader conv history observes calm spans]
  (let [invokes (positions #(and (= :switch (:f %)) (= :invoke (:type %))) history)
        completions (filter #(and (= :switch (:f %)) (not= :invoke (:type %))) history)]
    (for [[index attempts] (sort-by key (group-by #(get-in % [1 :value :index]) invokes))
          :let [[i {:keys [value time]}] (last attempts)
                request-time (:time (second (first attempts)))
                {:keys [from candidate attempt]} value
                end (or (some (fn [[j]] (when (> j i) j)) invokes) (count history))
                window (ops-between observes i end)
                calm-window (ops-between calm i end)
                completion (some #(when (= [index attempt]
                                           ((juxt :index :attempt) (:value %)))
                                    %)
                                 completions)
                settled #(#{candidate} (settled-leader %))
                start (or (get-in completion [:value :command-start]) time)
                after-start (filter #(>= (:time %) start) window)
                first-target-time (:time (some #(when (settled %) %) after-start))
                stable-time (:time (first-stable-op (:stable-samples conv) settled after-start))
                finish (or stable-time (:time completion) start)
                during-faults (vec (distinct
                                     (keep (fn [[from to pattern]]
                                             (when (and (<= from finish) (<= start to))
                                               pattern))
                                           spans)))
                earlier-faults (vec (remove (set during-faults)
                                            (distinct
                                              (keep (fn [[from to pattern]]
                                                      (when (and (<= from start) (<= request-time to))
                                                        pattern))
                                                    spans))))
                calm-after-stable (filter #(and stable-time (>= (:time %) stable-time))
                                          calm-window)]]
      (merge
        {:index index
         :from from
         :candidate candidate
         :attempts (count attempts)
         :during-faults during-faults
         :earlier-faults earlier-faults
         :request-time request-time
         :command-start-time start
         :first-target-time first-target-time
         :stable-time stable-time
         :result-time (:time completion)
         :type (:type completion)
         :valid? (boolean
                   (and (= :ok (:type completion))
                        stable-time
                        (or (every? settled calm-after-stable)
                            (>= (or (second (last (stable-runs settled calm-window))) 0)
                                (:stable-samples conv)))))
         :command-ms (get-in completion [:value :command-ms])
         :first-target-ms (elapsed-ms start first-target-time)
         :stable-ms (elapsed-ms start stable-time)}
        (select-keys (:value completion) [:result :error :message])))))

(defn- incomplete-transitions
  "An error for every planned transition index whose final attempt did not
  complete :ok (never run, cut off, failed or indeterminate), and for every
  :switch index outside the plan."
  [profile switches]
  (let [planned (set (range (count (profile/plan-transitions profile))))
        by-index (into {} (map (juxt :index identity)) switches)]
    (for [index (sort (into planned (keys by-index)))
          :let [{:keys [type error message]} (get by-index index)]
          :when (or (not= :ok type) (not (planned index)))]
      {:error (if (planned index) :transition-incomplete :transition-unplanned)
       :index index
       :final-type type
       :final-error error
       :message message})))

(defn- reachable-leaders
  "The leaders reported by the reachable nodes of OBSERVATIONS, ignoring the
  view of node SKIP."
  [observations skip]
  (set (keep :leader (remove #(or (not (:reachable? %)) (= skip (:node %)))
                             observations))))

(defn- fault-window
  "The :observe ops that count for the fault applied at history index I: after
  it, before the next fault starts (WINDOW-END, a history index), and until
  the fault ends, or the convergence timeout after it began if that is later.
  With AFTER-HEAL? until the convergence timeout after the fault ended instead,
  so that a leader returning right after the heal is still seen."
  [conv observes i start stop window-end after-heal?]
  (let [timeout (util/ms->nanos (:timeout-ms conv))
        deadline (when stop (if after-heal?
                              (+ (:time stop) timeout)
                              (max (:time stop) (+ (:time start) timeout))))]
    (cond->> (ops-between observes i window-end)
      deadline (filter #(<= (:time %) deadline)))))

(defn- leaderless?
  "True for an :observe op in which the reachable nodes all report no leader."
  [op]
  (let [reachable (filter :reachable? (get-in op [:value :observations]))]
    (boolean (and (seq reachable) (every? (comp nil? :leader) reachable)))))

(defn- no-leader
  "The first stretch of at least :stable-samples snapshots in a row in WINDOW
  (the fault's :observe ops) where no reachable node saw a leader: the cluster
  could not take writes. {:no-leader-ms from the first such snapshot to the
  first one with a leader again, :no-leader-open? true when the window ended
  first (the time is then a lower bound)}, or nil when there was no such
  stretch."
  [conv window]
  (let [groups (vec (partition-by leaderless? window))]
    (some (fn [[k group]]
            (when (and (leaderless? (first group))
                       (>= (count group) (:stable-samples conv)))
              (let [next-group (get groups (inc k))]
                {:no-leader-ms (elapsed-ms (:time (first group))
                                           (:time (first (or next-group [(last group)]))))
                 :no-leader-open? (nil? next-group)})))
          (map-indexed vector groups))))

(defn- failover
  "Failover caused by the fault that was applied at history index I: the leader
  before it (the one every reachable node reported in the last snapshot) was
  replaced by another node that the nodes other than the old leader agree on
  for :stable-samples snapshots in a row. Only snapshots until the next fault
  starts (WINDOW-END, a history index) and until the fault ends, or the
  convergence timeout after it began if that is later, count; a node that a
  planned switchover began to switch to after the heal is the plan's doing,
  not the fault's. {:failover-ms from the fault to the stable new leader,
  :failover-from, :failover-to}, or nil when the leader did not change. When a
  planned switchover to the new leader was already invoked, :failover-switch
  is its index: the snapshots cannot tell which of the two changed the leader,
  and a fault that paused the leader usually spoils such a switchover anyway,
  so the failover is reported with that note instead of being dropped."
  [conv history observes i start stop window-end]
  (let [old-leaders (reachable-leaders
                      (get-in (last (ops-between observes -1 i)) [:value :observations])
                      nil)
        old (when (= 1 (count old-leaders)) (first old-leaders))
        after-heal (set (keep-indexed
                          (fn [k op]
                            (when (and stop
                                       (< i k window-end)
                                       (= :switch (:f op))
                                       (= :invoke (:type op))
                                       (> (:time op) (:time stop)))
                              (get-in op [:value :candidate])))
                          history))
        new-leader (fn [op]
                     (let [leaders (reachable-leaders (get-in op [:value :observations]) old)
                           leader (first leaders)]
                       (when (and (= 1 (count leaders))
                                  (not= old leader)
                                  (not (after-heal leader)))
                         leader)))
        window (fault-window conv observes i start stop window-end false)
        stable-op (when old (first-stable-op (:stable-samples conv) new-leader window))
        leader (some-> stable-op new-leader)
        switch (when stable-op
                 (some (fn [[k op]]
                         (when (and (< i k window-end)
                                    (= :switch (:f op))
                                    (= :invoke (:type op))
                                    (= leader (get-in op [:value :candidate]))
                                    (<= (:time op) (:time stable-op)))
                           (get-in op [:value :index])))
                       (positions (constantly true) history)))]
    (when stable-op
      (cond-> {:failover-ms (elapsed-ms (:time start) (:time stable-op))
               :failover-from old
               :failover-to leader}
        switch (assoc :failover-switch switch)))))

(defn- faults
  "Each applied fault paired with the next heal, with one of three outcomes.
  Recovered: a valid topology is stable within the convergence timeout of the
  heal and before the next fault :start. Interrupted: not recovered, but the
  next fault :start came less than the convergence timeout after the heal, so
  the cluster never had its full time; it is neither a failure nor a timing
  sample. Otherwise it did not recover. :start and :stop are the nemesis
  completion times (history nanoseconds); :disturbed-until is when the fault
  stopped affecting the cluster: the time it settled again after the heal, the
  next fault :start when interrupted, and never (Long/MAX_VALUE) when it did
  not recover or was not healed. A fault that made the cluster elect another
  leader also carries :failover-ms, :failover-from and :failover-to (see
  `failover`), and one during which no node saw a leader for a while carries
  :no-leader-ms and :no-leader-open? (see `no-leader`)."
  [settled-leader conv history observes]
  (let [nemesis (positions #(= :nemesis (:process %)) history)
        starts (filter (fn [[_ op]] (fault/applied? op)) nemesis)
        stops (filter (fn [[_ op]] (fault/healed? op)) nemesis)
        next-start (fn [j] (some (fn [[k op]] (when (and (> k j) (= :start (:f op))) [k op]))
                                 nemesis))]
    (for [[i start] starts
          :let [[j stop] (some #(when (> (first %) i) %) stops)
                [next-index next-op] (when stop (next-start j))
                stable-op (when stop
                            (first-stable-op (:stable-samples conv)
                                             settled-leader
                                             (ops-between observes j (or next-index
                                                                         (count history)))))
                recovery-ms (when stop (elapsed-ms (:time stop) (:time stable-op)))
                recovered? (boolean (and recovery-ms
                                         (<= recovery-ms (:timeout-ms conv))))
                interrupted? (boolean (and stop next-op (not recovered?)
                                           (< (elapsed-ms (:time stop) (:time next-op))
                                              (:timeout-ms conv))))]]
      (merge
        {:pattern (:pattern start)
         :start (:time start)
         :stop (:time stop)
         :recovered? recovered?
         :interrupted? interrupted?
         :recovery-ms recovery-ms
         :disturbed-until (cond recovered? (:time stable-op)
                                interrupted? (:time next-op)
                                :else Long/MAX_VALUE)}
        (failover conv history observes i start stop (or next-index (count history)))
        (no-leader conv (fault-window conv observes i start stop
                                      (or next-index (count history)) true))))))

(defn- ms
  "X milliseconds as \"3912ms\", or \"-\" without a value."
  [x]
  (if x (str (Math/round (double x)) "ms") "-"))

(defn- median
  "Median of the non-empty collection XS of numbers."
  [xs]
  (let [v (vec (sort xs))
        n (count v)]
    (if (odd? n)
      (v (quot n 2))
      (/ (+ (v (dec (quot n 2))) (v (quot n 2))) 2.0))))

(defn- stats
  "\"median 8621ms [8330ms-10452ms]\" for the non-nil numbers in XS, or \"-\"."
  [xs]
  (let [xs (remove nil? xs)]
    (if (seq xs)
      (str "median " (ms (median xs)) " [" (ms (apply min xs)) "-" (ms (apply max xs)) "]")
      "-")))

(defn- aggregate-lines
  "Totals over the whole run. Calm switchovers (no fault disturbing the cluster while they
  ran) are summarised apart from those that overlapped a fault, because only
  the calm ones have timings comparable between runs and systems."
  [switchovers faults]
  (let [done (filter #(= :ok (:type %)) switchovers)
        calm (remove (comp seq :during-faults) done)
        faulted (filter (comp seq :during-faults) done)]
    (concat
      (when (seq calm)
        [(format "summary calm switchovers (%d, %d after an earlier fault): command %s, target %s, stable %s"
                 (count calm)
                 (count (filter (comp seq :earlier-faults) calm))
                 (stats (map :command-ms calm))
                 (stats (map :first-target-ms calm))
                 (stats (map :stable-ms calm)))])
      (when (seq faulted)
        [(format "summary switchovers during fault (%d): stable %s (%s)"
                 (count faulted)
                 (stats (map :stable-ms faulted))
                 (string/join ", " (map name (distinct (mapcat :during-faults faulted)))))])
      (when (seq faults)
        [(format "summary faults (%d of %d recovered, %d interrupted): recovery %s"
                 (count (filter :recovered? faults))
                 (count faults)
                 (count (filter :interrupted? faults))
                 (stats (map :recovery-ms (filter :recovered? faults))))])
      (when-let [gaps (seq (filter :no-leader-ms faults))]
        [(format "summary no leader (%d of %d faults%s): no leader %s"
                 (count gaps)
                 (count faults)
                 (if-let [n (seq (filter :no-leader-open? gaps))]
                   (str ", " (count n) " still without a leader when the window ended")
                   "")
                 (stats (map :no-leader-ms gaps)))])
      (when-let [failovers (seq (filter :failover-ms faults))]
        [(format "summary failovers (%d of %d faults%s): failover %s"
                 (count failovers)
                 (count faults)
                 (if-let [n (seq (filter :failover-switch failovers))]
                   (str ", " (count n) " with a planned switchover under way")
                   "")
                 (stats (map :failover-ms failovers)))]))))

(defn summary
  "Human-readable lines about the switchovers, faults and errors in a result."
  [{:keys [switchovers faults errors]}]
  (concat
    (for [{:keys [index from candidate attempts type error command-ms first-target-ms stable-ms
                  during-faults earlier-faults]}
          switchovers]
      (format "switch #%d %s -> %s: %s, %d attempt(s), command %s, target %s, stable %s, %s"
              index from candidate (name (or error type :incomplete)) attempts
              (ms command-ms) (ms first-target-ms) (ms stable-ms)
              (cond
                (seq during-faults)
                (str "during fault: " (string/join ", " (map name during-faults)))
                (seq earlier-faults)
                (str "calm (earlier fault: " (string/join ", " (map name earlier-faults)) ")")
                :else "calm")))
    (for [{:keys [pattern recovered? interrupted? recovery-ms
                  failover-ms failover-from failover-to failover-switch
                  no-leader-ms no-leader-open?]} faults]
      (format "fault %s: %s%s%s, recovery %s"
              (some-> pattern name)
              (cond recovered? "recovered"
                    interrupted? "interrupted by the next fault"
                    :else "NOT recovered")
              (if failover-ms
                (format ", failover %s (%s -> %s%s)" (ms failover-ms) failover-from failover-to
                        (if failover-switch
                          (str ", planned switchover #" failover-switch " was under way")
                          ""))
                "")
              (if no-leader-ms
                (str ", no leader " (when no-leader-open? ">") (ms no-leader-ms))
                "")
              (ms recovery-ms)))
    (aggregate-lines switchovers faults)
    (for [{:keys [error index message]} errors]
      (format "error %s%s%s" (some-> error name)
              (if index (str " (switch #" index ")") "")
              (if message (str ": " message) "")))))

(defn ha-checker
  "Checker over :switch, :observe and fault nemesis ops. Valid when every
  planned transition's final attempt completed :ok and settled, and every
  fault recovered or was interrupted by the next fault; :unknown when the history has neither switchovers nor
  observations."
  [profile]
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [history (vec history)
            settled-leader (settled-leader-fn profile)
            observes (positions #(and (= :observe (:f %)) (= :ok (:type %))) history)
            parts (vec (faults settled-leader (:convergence profile) history observes))
            spans (fault-spans parts)
            calm (remove (fn [[_ op]] (some (fn [[from to]] (<= from (:time op) to)) spans))
                         observes)
            switches (vec (switchovers settled-leader (:convergence profile) history observes calm spans))
            errors (into (if (and (seq switches) (empty? observes))
                           [{:error :no-observations
                             :message "switchovers present but no :observe snapshots"}]
                           [])
                         (incomplete-transitions profile switches))
            result {:valid? (if (and (empty? switches) (empty? observes))
                              :unknown
                              (and (empty? errors)
                                   (every? :valid? switches)
                                   (every? #(or (:recovered? %) (:interrupted? %)) parts)))
                    :switchovers switches
                    :faults parts
                    :errors errors}]
        (info (str "HA summary (valid? " (:valid? result) ")\n  "
                   (string/join "\n  " (summary result))))
        result))))
