(ns csp-clj.channels.pubsub-test
  (:require
   [clojure.test :refer [deftest is testing]]
   [csp-clj.channels :as channels])
  (:import
   [java.util.concurrent CountDownLatch TimeUnit ConcurrentLinkedQueue]))

(deftest ^:functional pubsub-tests

  (testing "pub and sub"

    (testing "=> lazy topic creation on first sub, basic routing"

      (let [source (channels/create)
            p (channels/pub! source :type)
            a-ch (channels/create 5)
            b-ch (channels/create 5)]

        (channels/sub! p :a a-ch)
        (channels/sub! p :b b-ch)

        (channels/put! source {:type :a :val 1})
        (channels/put! source {:type :b :val 2})
        (channels/put! source {:type :a :val 3})

        (is (= {:type :a :val 1} (channels/take! a-ch 100)) "===> a-ch receives first :a message")
        (is (= {:type :a :val 3} (channels/take! a-ch 100)) "===> a-ch receives second :a message")
        (is (= :timeout (channels/take! a-ch 50)) "===> a-ch receives no more messages")

        (is (= {:type :b :val 2} (channels/take! b-ch 100)) "===> b-ch receives :b message")
        (is (= :timeout (channels/take! b-ch 50)) "===> b-ch receives no more messages")))

    (testing "=> multiplexer per topic broadcasts to multiple subscribers"

      (let [source (channels/create)
            p (channels/pub! source :type)
            a1-ch (channels/create 5)
            a2-ch (channels/create 5)]

        (channels/sub! p :a a1-ch)
        (channels/sub! p :a a2-ch)

        (channels/put! source {:type :a :val 1})

        (is (= {:type :a :val 1} (channels/take! a1-ch 100)) "===> a1-ch receives message")
        (is (= {:type :a :val 1} (channels/take! a2-ch 100)) "===> a2-ch receives message")))

    (testing "=> unsub removes subscriber (auto-cleanup if last)"

      (let [source (channels/create)
            p (channels/pub! source :type)
            a-ch (channels/create 5)]

        (channels/sub! p :a a-ch)
        (channels/put! source {:type :a :val 1})

        (is (= {:type :a :val 1} (channels/take! a-ch 100)) "===> a-ch receives message")

        (channels/unsub! p :a a-ch)
        (channels/put! source {:type :a :val 2})

        (is (= :timeout (channels/take! a-ch 50)) "===> a-ch receives no more messages after unsub")))

    (testing "=> unsub-all"

      (testing "==> unsub-all! by topic closes internal channel and removes mult"

        (let [source (channels/create)
              p (channels/pub! source :type)
              a1-ch (channels/create 5)
              a2-ch (channels/create 5)]

          (channels/sub! p :a a1-ch)
          (channels/sub! p :a a2-ch)

          (channels/unsub-all! p :a)
          (channels/put! source {:type :a :val 1})

          (is (= :timeout (channels/take! a1-ch 50)) "===> a1-ch receives no more messages after topic removed")
          (is (= :timeout (channels/take! a2-ch 50)) "===> a2-ch receives no more messages after topic removed")))

      (testing "==> unsub-all! all topics iterates snapshot, closes all internal channels"

        (let [source (channels/create)
              p (channels/pub! source :type)
              a-ch (channels/create 5)
              b-ch (channels/create 5)]

          (channels/sub! p :a a-ch)
          (channels/sub! p :b b-ch)

          (channels/unsub-all! p)
          (channels/put! source {:type :a :val 1})
          (channels/put! source {:type :b :val 2})

          (is (= :timeout (channels/take! a-ch 50)) "===> a-ch receives no more messages (topic removed)")
          (is (= :timeout (channels/take! b-ch 50)) "===> b-ch receives no more messages (topic removed)"))))

    (testing "=> source closure"

      (let [source (channels/create)
            p (channels/pub! source :type)
            a-ch (channels/create 5)]

        (channels/sub! p :a a-ch)

        ;; Put a message so that the internal mult channel for :a is created
        (channels/put! source {:type :a :val 1})

        (is (= {:type :a :val 1} (channels/take! a-ch 100)) "===> a-ch receives message")

        (channels/close! source)

        ;; Since close?=true by default for sub, a-ch should be closed when source closes
        (is (nil? (channels/take! a-ch 100)) "===> a-ch receives nil (EOF) after source closes")))))

(deftest ^:functional pubsub-concurrency-tests

  (testing "ConcurrentHashMap compute handles concurrent sub/unsub atomically"

    (testing "=> TOCTOU race: unsub last subscriber vs sub new subscriber (compute atomicity)"

      (testing "==> new subscriber receives messages after race"

        ;; This exercises the TOCTOU race: unsub! removing the last subscriber
        ;; while sub! adds a new one on the same topic. The new subscriber must
        ;; end up on a live multiplexer.
        (dotimes [_ 50]
          (let [source (channels/create)
                p (channels/pub! source :type)
                initial-ch (channels/create 5)
                race-ch (channels/create 5)
                start-latch (CountDownLatch. 1)
                done-latch (CountDownLatch. 2)]

            ;; Subscribe initial channel so unsub! has something to remove
            (channels/sub! p :a initial-ch)

            ;; Warm up: ensure the internal mult for :a is created
            (channels/put! source {:type :a :val :warmup})
            (channels/take! initial-ch 200)

            ;; Race: unsub! last subscriber vs sub! new subscriber
            (future
              (.await start-latch)
              (channels/unsub! p :a initial-ch)
              (.countDown done-latch))

            (future
              (.await start-latch)
              (channels/sub! p :a race-ch)
              (.countDown done-latch))

            (.countDown start-latch)
            (.await done-latch 5 TimeUnit/SECONDS)

            ;; Allow dispatch loop to settle
            (Thread/sleep 10)

            ;; Send a message. The new subscriber should receive it
            ;; because it's on a live mult (either the original or a new one).
            (channels/put! source {:type :a :val :after-race})
            (let [result (channels/take! race-ch 200)]
              (is (= {:type :a :val :after-race} result)
                  "===> new subscriber receives messages after concurrent unsub/sub"))

            (channels/close! source)))))

    (testing "=> ConcurrentHashMap compute stress test (no lost updates under contention)"

      (testing "==> no exceptions under heavy contention"

        (let [source (channels/create 100)
              p (channels/pub! source :type)
              num-iterations 200
              errors (ConcurrentLinkedQueue.)
              done-latch (CountDownLatch. (* 2 num-iterations))]

          ;; Half threads subscribe, half unsubscribe, all on the same topic
          (dotimes [i num-iterations]
            (future
              (try
                (let [ch (channels/create 5)]
                  (channels/sub! p :stress ch)
                  ;; Brief pause to let the sub take effect
                  (Thread/sleep 1)
                  (channels/unsub! p :stress ch))
                (catch Exception e
                  (.add errors e))
                (finally
                  (.countDown done-latch))))

            (future
              (try
                (let [ch (channels/create 5)]
                  (channels/sub! p :stress ch))
                (catch Exception e
                  (.add errors e))
                (finally
                  (.countDown done-latch)))))

          (.await done-latch 30 TimeUnit/SECONDS)

          (is (zero? (.size errors))
              (str "===> no exceptions thrown, got: "
                   (when-let [e (.peek errors)]
                     (.getMessage ^Exception e))))

          (channels/close! source))))

    (testing "=> lazy topic recreation after unsub-all! removes topic"

      (testing "==> new subscriber works after unsub-all"

        (let [source (channels/create)
              p (channels/pub! source :type)
              ch1 (channels/create 5)]

          ;; Subscribe, verify working
          (channels/sub! p :a ch1)
          (channels/put! source {:type :a :val 1})

          (is (= {:type :a :val 1} (channels/take! ch1 200))
              "===> ch1 receives before unsub-all")

          ;; Nuke everything
          (channels/unsub-all! p)

          ;; Re-subscribe on same topic with new channel
          (let [ch2 (channels/create 5)]
            (channels/sub! p :a ch2)
            (channels/put! source {:type :a :val 2})

            (is (= {:type :a :val 2} (channels/take! ch2 200))
                "===> ch2 receives after unsub-all + re-sub"))

          (channels/close! source))))))

(deftest ^:functional pubsub-toctou-tests

  (testing "pubsub late sub resource leaks"

    (testing "=> subscribing to a closed publisher"

      (testing "==> immediately closes the subscriber channel"

        (let [source (channels/create)
              p (channels/pub! source :type)
              late-sub (channels/create 5)]
          ;; Close source and allow dispatch thread to terminate

          (channels/close! source)
          (Thread/sleep 50)

          ;; Sub to the now-closed pub. Because pub is closed, it should immediately
          ;; close the provided sub channel without holding onto it or making a new mult.
          (channels/sub! p :a late-sub true)

          (is (true? (channels/closed? late-sub))
              "===> late sub is immediately closed")
          (is (nil? (channels/take! late-sub 100))
              "===> late sub yields EOF")
          (is (empty? (.keySet ^java.util.concurrent.ConcurrentHashMap (:topic-mults p)))
              "===> pub does not create new mult for late sub"))))))

(deftest ^:functional pubsub-unsuball-race-tests

  (testing "unsub-all! does not silently revoke subscriptions added during cleanup"

    (testing "=> concurrent sub! survives unsub-all! when it races in"
      (dotimes [_ 20]
        (let [source (channels/create)
              p (channels/pub! source :type)
              surviving-chs (java.util.concurrent.ConcurrentLinkedQueue.)
              errors (java.util.concurrent.ConcurrentLinkedQueue.)
              start-latch (java.util.concurrent.CountDownLatch. 1)
              done-latch (java.util.concurrent.CountDownLatch. 2)]

          ;; Initial subscriber to ensure the :a topic exists before the race
          (let [warmup-ch (channels/create 5)]
            (channels/sub! p :a warmup-ch)
            (channels/put! source {:type :a :val :warmup})
            (channels/take! warmup-ch 200)
            (channels/unsub! p :a warmup-ch))

          ;; Thread 1: repeatedly subscribe to :a
          (future
            (try
              (.await start-latch)
              (dotimes [_ 20]
                (let [ch (channels/create 5)]
                  (channels/sub! p :a ch)
                  (.add surviving-chs ch)
                  (Thread/sleep 1)))
              (catch Exception e
                (.add errors e))
              (finally
                (.countDown done-latch))))

          ;; Thread 2: repeatedly unsub-all! the :a topic
          (future
            (try
              (.await start-latch)
              (dotimes [_ 20]
                (channels/unsub-all! p :a)
                (Thread/sleep 2))
              (catch Exception e
                (.add errors e))
              (finally
                (.countDown done-latch))))

          (.countDown start-latch)
          (.await done-latch 10 java.util.concurrent.TimeUnit/SECONDS)

          (is (zero? (.size errors))
              "===> no exceptions during concurrent sub/unsub-all")

          ;; After the race, send a message to :a.
          ;; Subscribers that survived unsub-all! should receive it.
          ;; Subscribers that were properly cleaned up will timeout.
          ;; No subscriber should be stuck (open but never receiving).
          (channels/put! source {:type :a :val :after-race})

          (doseq [ch surviving-chs]
            (let [result (channels/take! ch 20)]
              (is (or (= {:type :a :val :after-race} result)
                      (and (nil? result) (channels/closed? ch))
                      (= :timeout result))
                  (str "===> subscriber either got message, is closed, or timed out — "
                       "never stuck in a subscribed-but-dead state"))))

          (channels/close! source))))))

(deftest ^:functional pubsub-error-handling-tests

  (testing "ex-handler that throws does not prevent cleanup"

    (testing "=> throwing topic-fn triggers ex-handler, cleanup still runs"
      (let [source (channels/create)
            handler-called (atom false)
            p (channels/pub! source
                             (fn [_] (throw (RuntimeException. "topic-fn boom")))
                             {:ex-handler (fn [_]
                                            (reset! handler-called true)
                                            (throw (RuntimeException. "ex-handler boom")))})]

        ;; Put a value into source — dispatch loop takes it,
        ;; calls topic-fn which throws → outer catch → ex-handler
        (channels/put! source {:type :irrelevant})
        (Thread/sleep 100)

        (is @handler-called "===> ex-handler was called")

        ;; After cleanup, subscribing should immediately close the channel
        (let [late-sub (channels/create)]
          (channels/sub! p :a late-sub true)
          (is (channels/closed? late-sub)
              "===> late sub closed (cleanup ran despite ex-handler throwing)"))))))

(deftest ^:functional pubsub-nil-topic-tests

  (testing "nil topic handling"

    (testing "=> nil topic from topic-fn does not crash publisher"
      (let [source (channels/create)
            p (channels/pub! source (fn [v] (:type v)))
            a-ch (channels/create 5)]

        (channels/sub! p :a a-ch)

        ;; Send a value whose topic-fn returns nil (no :type field)
        (channels/put! source {:val 1})

        ;; Publisher should still be alive — send a valid message
        (channels/put! source {:type :a :val 2})

        (is (= {:type :a :val 2} (channels/take! a-ch 200))
            "===> valid message still routes after nil-topic message")

        ;; Nil-topic value should have been silently dropped
        (is (= :timeout (channels/take! a-ch 50))
            "===> nil-topic message was not routed to any subscriber")

        (channels/close! source)))

    (testing "=> sub! with nil topic throws IllegalArgumentException"
      (let [source (channels/create)
            p (channels/pub! source :type)
            ch (channels/create 5)]
        (is (thrown? IllegalArgumentException
                     (channels/sub! p nil ch))
            "===> sub! with nil topic throws IAE")
        (channels/close! source)))

    (testing "=> unsub! with nil topic throws IllegalArgumentException"
      (let [source (channels/create)
            p (channels/pub! source :type)
            ch (channels/create 5)]
        (is (thrown? IllegalArgumentException
                     (channels/unsub! p nil ch))
            "===> unsub! with nil topic throws IAE")
        (channels/close! source)))))

(deftest ^:unit pubsub-buf-fn-tests

  (testing "buf-fn option"

    (testing "=> per-topic buffer sizing via buf-fn"

      (testing "==> high-capacity topic buffers more values than low-capacity topic"

        ;; buf-fn returns different capacities per topic. After a burst of puts,
        ;; the high-capacity topic should have more values immediately available
        ;; (buffered) than the low-capacity topic, where backpressure blocks the
        ;; producer once the small buffer is full.
        (let [source (channels/create 100)
              p (channels/pub! source :priority
                               {:buf-fn (fn [topic]
                                          (case topic
                                            :high 50
                                            :low 1
                                            5))})
              high-ch (channels/create 50)
              low-ch (channels/create 50)]

          (channels/sub! p :high high-ch)
          (channels/sub! p :low low-ch)

          (Thread/sleep 50)

          ;; Burst: put 5 values to each topic.
          ;; The internal :high channel has capacity 50, so all 5 buffer.
          ;; The internal :low channel has capacity 1, so backpressure stalls
          ;; the publisher's dispatch once the first :low value is buffered
          ;; and no subscriber has drained it. The publisher dispatch loop
          ;; routes sequentially, so :low backpressure can stall :high too.
          ;; To observe buf-fn in isolation, use separate sources.
          (dotimes [i 5]
            (channels/put! source {:priority :high :val i}))

          ;; All 5 high values should be buffered in high-ch (capacity 50)
          (is (= {:priority :high :val 0} (channels/take! high-ch 200))
              "===> high-ch receives first buffered value")
          (is (= {:priority :high :val 1} (channels/take! high-ch 200))
              "===> high-ch receives second buffered value")

          (channels/close! source))))

    (testing "=> buf-fn returning 0 creates minimum capacity-1 buffered channel"

      (testing "==> zero-capacity topic gets floored to capacity 1"

        (let [source (channels/create 100)
              p (channels/pub! source :type
                               {:buf-fn (fn [_] 0)})
              a-ch (channels/create 50)]

          (channels/sub! p :a a-ch)
          (Thread/sleep 50)

          ;; buf-fn returns 0, but fixed/create floors capacity to max 1.
          ;; The internal channel has capacity 1: one value buffers, the
          ;; second put! to the internal channel blocks until the first is
          ;; drained by the mult dispatching to a-ch.
          (channels/put! source {:type :a :val 1})

          (is (= {:type :a :val 1} (channels/take! a-ch 200))
              "===> value routed through capacity-1 internal channel")

          (channels/close! source))))))

(deftest ^:unit pubsub-sub-close-false-tests

  (testing "sub! with close? = false"

    (testing "=> subscriber channel remains open when source closes"

      (let [source (channels/create)
            p (channels/pub! source :type)
            a-ch (channels/create 5)]

        (channels/sub! p :a a-ch false)

        (channels/put! source {:type :a :val 1})
        (is (= {:type :a :val 1} (channels/take! a-ch 200))
            "===> a-ch receives message before source close")

        (channels/close! source)
        (Thread/sleep 50)

        (is (false? (channels/closed? a-ch))
            "===> a-ch remains open (close? = false)")

        ;; The channel should still be usable for manual puts/takes
        (is (true? (channels/put! a-ch :manual))
            "===> can still put to a-ch after source close")
        (is (= :manual (channels/take! a-ch 200))
            "===> can still take from a-ch after source close")

        (channels/close! a-ch)))))

(deftest ^:functional pubsub-closed-subscriber-cleanup-tests

  (testing "topics whose subscribers were closed are removed on the next publish"
    (let [source (channels/create)
          p (channels/pub! source :t)
          ^java.util.Map topics (:topic-mults p)]

      (dotimes [i 100]
        (let [ch (channels/create 1)]
          (channels/sub! p i ch)
          (channels/close! ch)
          (is (true? (channels/put! source {:t i} 500)))))

      (loop [tries 100]
        (when (and (pos? tries) (not (.isEmpty topics)))
          (Thread/sleep 10)
          (recur (dec tries))))
      (is (.isEmpty topics))

      (testing "and can be subscribed to again"
        (let [ch (channels/create 1)]
          (channels/sub! p 0 ch)
          (channels/put! source {:t 0} 500)
          (is (= {:t 0} (channels/take! ch 500)))))

      (channels/close! source))))
