(ns jepsen.ha.fault
  "Faults injected during the run: network partitions (the stock Jepsen
  partitioner with a randomly chosen grudge pattern) and faults of the leader's
  Postgres (SIGSTOP/SIGCONT or SIGKILL of its processes, built on the stock
  node-start-stopper). One :start op applies a fault, one :stop op ends it."
  (:require [clojure.tools.logging :refer [info]]
            [jepsen.control :as control]
            [jepsen.generator :as generator]
            [jepsen.nemesis :as nemesis]))

(def grudges
  "Grudge functions behind Jepsen's partition-random-node, -random-halves and
  -majorities-ring nemeses; each maps a node list to a grudge."
  {:random-node (comp nemesis/complete-grudge nemesis/split-one)
   :random-halves (comp nemesis/complete-grudge nemesis/bisect shuffle)
   :majorities-ring nemesis/majorities-ring})

(def partition-patterns
  "The network partition patterns, in a stable order."
  (vec (sort (keys grudges))))

(def postgres-patterns
  "Faults of the leader's Postgres: its processes are stopped (:pause-postgres,
  resumed at :stop) or killed (:kill-postgres, left for the HA agent to
  restart)."
  [:pause-postgres :kill-postgres])

(def patterns
  "Every fault pattern a profile may ask for."
  (into partition-patterns postgres-patterns))

(defn start
  "One :start op. For a partition the grudge is computed from the pattern when
  the op is emitted; a Postgres fault carries no value, its target is chosen
  when the nemesis runs it. The pattern name stays on the op for the checker."
  [pattern]
  (generator/once
    (fn [test _context]
      {:type :info
       :f :start
       :pattern pattern
       :value (when-let [grudge (grudges pattern)]
                (grudge (:nodes test)))})))

(def stop
  "One :stop op that heals the network."
  (generator/once {:type :info :f :stop :value nil}))

(defn- node-results?
  "True when VALUE is a {node result} map in which every result is a vector
  starting with one of MARKERS: what node-start-stopper returns for the nodes
  it acted on. The invocation of a partition carries a grudge, whose values
  are sets, so it does not match."
  [markers value]
  (and (map? value)
       (seq value)
       (every? (fn [[_ result]]
                 (and (sequential? result) (contains? markers (first result))))
               value)))

(defn applied?
  "True for the nemesis completion of a :start op: the grudge is in place, or
  Postgres on the target node is paused or killed."
  [event]
  (and (= :nemesis (:process event))
       (= :start (:f event))
       (or (and (sequential? (:value event))
                (= :isolated (first (:value event))))
           (node-results? #{:paused :killed} (:value event)))))

(defn healed?
  "True for the nemesis completion of a :stop op: the network is healed, or
  the paused Postgres is resumed (a killed one is left to restart)."
  [event]
  (and (= :nemesis (:process event))
       (= :stop (:f event))
       (or (= :network-healed (:value event))
           (node-results? #{:resumed :restarting} (:value event)))))

(defn logged
  "Wrap NEM so that each applied fault and each heal is logged in one line."
  [nem]
  (reify nemesis/Nemesis
    (setup! [_ test] (logged (nemesis/setup! nem test)))
    (invoke! [_ test op]
      (let [done (nemesis/invoke! nem test op)]
        (cond (and (applied? done) (sequential? (:value done)))
              (info "partition applied:" (name (:pattern op))
                    (pr-str (second (:value done))))
              (applied? done) (info "fault applied:" (name (:pattern op))
                                    (pr-str (:value done)))
              (and (healed? done) (map? (:value done)))
              (info "fault ended:" (pr-str (:value done)))
              (healed? done) (info "partition healed"))
        done))
    (teardown! [_ test] (nemesis/teardown! nem test))))

(defn- signal-postgres!
  "Send SIGNAL to every Postgres process on the node the control session is
  bound to. False when there is none: pkill then exits with status 1."
  [signal]
  (try
    (control/exec :pkill (str "-" signal) :-x "postgres")
    true
    (catch clojure.lang.ExceptionInfo e
      (when-not (= 1 (:exit (ex-data e)))
        (throw e))
      false)))

(defn postgres-nemesis
  "Nemesis for the Postgres faults of the node LEADER-HOST-FN returns for the
  test (nil: no target, nothing happens). :pause-postgres stops the processes
  on :start and resumes them on :stop; :kill-postgres kills them on :start
  and leaves the restart to the HA agent. A :start that finds no Postgres
  process answers :no-process and does not count as an applied fault."
  [pattern leader-host-fn]
  (let [target (fn [test _nodes] (leader-host-fn test))]
    (case pattern
      :pause-postgres
      (nemesis/node-start-stopper
        target
        (fn [_ _] [(if (signal-postgres! "STOP") :paused :no-process) "postgres"])
        (fn [_ _] (signal-postgres! "CONT") [:resumed "postgres"]))
      :kill-postgres
      (nemesis/node-start-stopper
        target
        (fn [_ _] [(if (signal-postgres! "KILL") :killed :no-process) "postgres"])
        (fn [_ _] [:restarting "postgres"])))))

(defn router
  "Nemesis that sends a :start op to the nemesis registered for its :pattern
  in NEMESES ({pattern nemesis}) and the matching :stop to the one that
  started last, or to DEFAULT when none did (so a final :stop still heals the
  network). Tears everything down, ending a fault that is still active."
  [nemeses default]
  (let [active (atom nil)
        all (conj (vec (distinct (vals nemeses))) default)]
    (reify nemesis/Nemesis
      (setup! [this test]
        (doseq [n all] (nemesis/setup! n test))
        this)
      (invoke! [_ test op]
        (case (:f op)
          :start (let [n (get nemeses (:pattern op) default)]
                   (reset! active n)
                   (nemesis/invoke! n test op))
          :stop (let [n (or @active default)]
                  (reset! active nil)
                  (nemesis/invoke! n test op))
          (nemesis/invoke! default test op)))
      (teardown! [_ test]
        (when-let [n @active]
          (try (nemesis/invoke! n test {:type :info :f :stop :value nil})
               (catch Throwable t
                 (info "could not end the active fault:" (.getMessage t)))))
        (doseq [n all] (nemesis/teardown! n test))))))

(defn faults-nemesis
  "The fault nemesis: the stock partitioner for the network patterns and
  LEADER-HOST-FN's node for the Postgres ones."
  [leader-host-fn]
  (router (into {} (map (fn [pattern] [pattern (postgres-nemesis pattern leader-host-fn)]))
                postgres-patterns)
          (nemesis/partitioner)))

(defn pause-seconds
  "A random pause before a fault: between 0 and MAX-SECONDS."
  [max-seconds]
  (* max-seconds (rand)))

(defn cycles
  "Nemesis generator for CYCLES faults: sleep a random time between 0 and
  MAX-PAUSE-SECONDS, apply a fault of a random one of PATTERNS, hold it for
  DURATION-SECONDS, end it. A killed Postgres is not held: the :stop follows
  at once, so the recovery time counts from the kill. A pause shorter than the
  cluster needs to recover lets the next fault cut in; the checker reports
  that fault as interrupted rather than failed."
  [patterns cycles duration-seconds max-pause-seconds]
  (let [patterns (vec patterns)]
    (mapcat (fn [_]
              (let [pattern (rand-nth patterns)]
                (concat [(generator/sleep (pause-seconds max-pause-seconds))
                         (start pattern)]
                        (when-not (= :kill-postgres pattern)
                          [(generator/sleep duration-seconds)])
                        [stop])))
            (range cycles))))
