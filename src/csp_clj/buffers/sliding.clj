(ns csp-clj.buffers.sliding
  "Sliding buffer: when at capacity, adding a value discards the oldest one.

   This buffer is not thread-safe. Thread safety is provided by the
   channel implementation."
  (:require
   [csp-clj.protocols.buffer :as protocol])
  (:import
   [java.util ArrayDeque]))

(set! *warn-on-reflection* true)

(deftype SlidingBuffer [^ArrayDeque queue capacity]
  protocol/Buffer

  ;; Never full, so puts never block
  (full? [_]
    false)

  (add! [_ value]
    (when (>= (.size queue) capacity)
      (.pollFirst queue))
    (.addLast queue value))

  (remove! [_]
    (.pollFirst queue))

  (size [_]
    (.size queue))

  (capacity [_]
    capacity))

(defn create
  "Create a sliding buffer with the specified capacity.

   Capacity is always at least 1."
  [capacity]
  (let [capacity (max 1 (int capacity))]
    (->SlidingBuffer (ArrayDeque. capacity) capacity)))
