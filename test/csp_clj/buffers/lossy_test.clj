(ns csp-clj.buffers.lossy-test
  (:require
   [clojure.test :refer [deftest is testing]]
   [csp-clj.core :as csp]))

(defn- drain [ch]
  (csp/close! ch)
  (loop [out []]
    (if-some [v (csp/take! ch 500)]
      (recur (conj out v))
      out)))

(deftest ^:unit lossy-buffer-tests

  (testing "puts never block and values are discarded by policy"
    (doseq [[buffer expected] [[csp/dropping-buffer [0 1 2]]
                               [csp/sliding-buffer [7 8 9]]]]
      (let [ch (csp/channel (buffer 3))]
        (dotimes [i 10]
          (is (true? (csp/put! ch i 100))))
        (is (= expected (drain ch))))))

  (testing "select! puts complete on a full buffer"
    (doseq [buffer [csp/dropping-buffer csp/sliding-buffer]]
      (let [ch (csp/channel (buffer 1))]
        (csp/put! ch :a)
        (is (= [ch :put true] (csp/select! [[ch :put :b]] {:timeout 100}))))))

  (testing "a waiting taker receives the value directly"
    (let [ch (csp/channel (csp/dropping-buffer 1))
          t (future (csp/take! ch 1000))]
      (Thread/sleep 20)
      (csp/put! ch :v)
      (is (= :v (deref t 1000 :hung))))))

(deftest ^:functional pubsub-lossy-topic-tests

  (testing "a topic with a lossy buffer does not stall the publisher"
    (let [source (csp/channel)
          p (csp/pub! source :t {:buf-fn (fn [_] (csp/sliding-buffer 1))})
          stuck (csp/channel)
          live (csp/channel 10)]
      (csp/sub! p :stuck stuck)
      (csp/sub! p :live live)

      (dotimes [i 20]
        (is (true? (csp/put! source {:t :stuck :i i} 500))))
      (is (true? (csp/put! source {:t :live} 500)))
      (is (= {:t :live} (csp/take! live 500)))
      (csp/close! source)
      (csp/close! stuck))))
