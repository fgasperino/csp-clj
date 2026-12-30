(ns csp-clj.channels.select
  "Implementation of select!. Kept apart from csp-clj.channels so that other
   channel namespaces (the multiplexer) can use it without a dependency cycle."
  (:require
   [csp-clj.protocols.selectable :as selectable-protocol]
   [csp-clj.channels.waiters :as waiters]))

(set! *warn-on-reflection* true)

(defn select!
  "Completes one of several channel operations. See csp-clj.channels/select!
   for the operation and result formats."
  [operations timeout]
  (when (empty? operations)
    (throw (IllegalArgumentException. "select! requires at least one operation")))

  (let [n (count operations)
        start-idx (if (> n 1) (java.util.concurrent.ThreadLocalRandom/current) 0)
        start-idx (if (> n 1) (.nextInt ^java.util.concurrent.ThreadLocalRandom start-idx n) 0)]

    ;; Fast path: Try non-blocking operations
    ;; Keep track of closed channels to handle the :shutdown case
    (loop [i 0
           closed-count 0
           last-closed-res nil]
      (if (< i n)
        (let [idx (if (> n 1) (unchecked-remainder-int (unchecked-add-int start-idx i) n) 0)
              op-def (nth operations idx)
              ch (first op-def)
              op (second op-def)
              value (if (= op :put) (nth op-def 2) nil)
              res (selectable-protocol/try-nonblock! ch op value)]
          (cond
            (= res :csp-clj.channels.waiters/pending)
            ;; Still blocked on this one
            (recur (inc i) closed-count last-closed-res)

            (or (and (= op :take) (nil? (nth res 2)))
                (and (= op :put) (false? (nth res 2))))
            ;; Channel is closed.
            (recur (inc i) (inc closed-count) res)

            :else
            ;; Fast path succeeded (e.g. got a value or put succeeded)
            res))

        ;; If we checked all channels and none were ready
        (if (= closed-count n)
          [nil :other :shutdown]

          (if (> closed-count 0)
            ;; If some are closed, return one of the closed results immediately
            last-closed-res

            ;; Slow path: We must wait
            (let [commit (waiters/new-commit)
                  ;; Create the AltsWaiters and enqueue them
                  waiters (object-array n)]

              ;; Enqueue all waiters in pseudo-random order for fairness
              (loop [i 0]
                (when (< i n)
                  (let [idx (if (> n 1) (unchecked-remainder-int (unchecked-add-int start-idx i) n) 0)
                        op-def (nth operations idx)
                        ch (first op-def)
                        op (second op-def)
                        waiter (if (= op :take)
                                 (waiters/->AltsTakeWaiter commit ch)
                                 (waiters/->AltsPutWaiter commit ch (nth op-def 2)))]
                    (aset waiters idx waiter)
                    (selectable-protocol/wait! ch waiter)
                    (recur (inc i)))))

              ;; Park and wait
              (let [final-state (waiters/park-and-wait commit timeout)]
                (loop [i 0]
                  (when (< i n)
                    (let [op-def (nth operations i)
                          ch (first op-def)
                          waiter (aget waiters i)]
                      (selectable-protocol/cancel-wait! ch waiter)
                      (recur (inc i)))))
                (cond
                  (identical? final-state waiters/TIMEOUT) [nil :other :timeout]
                  (identical? final-state waiters/INTERRUPTED) [nil :other :interrupted]
                  :else final-state)))))))))
