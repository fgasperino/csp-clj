(ns csp-clj.channels.queued
  "The channel implementation behind both buffered and unbuffered channels.

   Use csp-clj.channels.buffered/create or csp-clj.channels.unbuffered/create
   to construct one."
  (:require
   [csp-clj.channels.waiters :as waiters]
   [csp-clj.protocols.channel :as channel-protocol]
   [csp-clj.protocols.buffer :as buffer-protocol]
   [csp-clj.protocols.selectable :as selectable-protocol])
  (:import
   [java.util ArrayDeque]
   [java.util.concurrent.locks ReentrantLock]
   [java.util.concurrent.atomic AtomicBoolean]))

(set! *warn-on-reflection* true)

;; QueuedChannel implements both channel kinds. `buf` is a Buffer for a
;; buffered channel (FIFO, asynchronous up to capacity) and nil for an
;; unbuffered one (synchronous rendezvous: every put! waits for a take!).
;;
;; CONCURRENCY MODEL
;;
;; All mutable state is protected by a single ReentrantLock (monitor pattern).
;; CRITICAL INVARIANT: The lock is NEVER held while parking a virtual thread.
;;
;; TWO-PHASE COMMIT PATTERN (AND FAST PATHS)
;;
;; Blocking operations use the csp-clj.channels.waiters namespace:
;; - Commit: Holds thread reference and mutable state (nil=pending, else=result)
;; - Waiters: Encapsulate operation (take/put) and associated Commit
;; - park-and-wait: Parks thread, waits for another thread to complete the commit
;;
;; Fast paths (buffer hit, closed-under-lock, rendezvous with a waiting partner)
;; complete synchronously under the channel lock and return directly WITHOUT
;; allocating a Commit/Waiter. Only the blocking branch (no partner and no
;; buffer space / no putter) allocates a Commit + Waiter, enqueues it, releases
;; the lock, and parks in phase 2.
;;
;; DESIGN NOTE — lost invariant: previously every operation, fast or slow, had
;; its own Commit so the code followed a single uniform shape (phase 1 produces
;; a commit state, phase 2 reads it). Fast paths now bypass that machinery.
;; Concurrency safety is preserved because:
;;   - the active side holds the channel lock through phase 1, so no third party
;;     can observe or interfere with a fast-path operation;
;;   - the PARTNER side of a rendezvous is still fulfilled through the locked
;;     try-commit! (so racing with the partner's timeout/interrupt/another
;;     select! is still handled correctly);
;;   - backpressure relief in take! still uses try-commit! on polled putters;
;;   - memory visibility is provided by ReentrantLock's unlock fence and the
;;     volatile AtomicBoolean `closed`, NOT by the Commit's volatile state.
;; Future features that require "every in-flight operation has a Commit"
;; (cancellation, observation, tracing) must special-case these fast paths or
;; be scoped to blocking operations only.
;;
;; Phase 1 (under lock): Check if operation can complete. If not, create Commit
;; and add Waiter to takes/puts queue. Release lock.
;;
;; Phase 2 (after unlock): Park thread via park-and-wait. Another thread will
;; call try-commit! or try-match! to atomically set state and unpark.
;;
;; STATE TRANSITIONS
;;
;; put!:
;; - takes queue non-empty: Direct handoff via try-commit! on the taker (rendezvous)
;; - buffer has space: Add to buffer, return true directly
;; - otherwise: Enqueue Commit/Waiter in puts, park
;;
;; take!:
;; - buffer non-empty: Remove from buffer, return value directly
;;   - Then: Pull from puts queue to refill buffer (backpressure relief)
;; - puts queue non-empty (unbuffered): Direct handoff from the putter
;; - closed: Return nil (EOF) directly
;; - otherwise: Enqueue Commit/Waiter in takes, park
;;
;; SELECT INTEGRATION
;;
;; Implements Selectable protocol for multi-channel operations. See
;; csp-clj.channels.waiters/AltsTakeWaiter and AltsPutWaiter for details.
;;
;; FIELDS
;;
;; ^ReentrantLock lock - Mutex protecting all mutable state
;; buf - Buffer instance (access only under lock), or nil when unbuffered
;; ^ArrayDeque takes - Queue of TakeWaiter/AltsTakeWaiter (blocked takers)
;; ^ArrayDeque puts - Queue of PutWaiter/AltsPutWaiter (blocked putters)
;; ^AtomicBoolean closed - Thread-safe closed flag (fast-path check outside lock)
;;
;; See also: csp-clj.channels.waiters

;; PHASE-1 HELPERS
;;
;; The locked phase of every channel operation lives in these top-level
;; functions rather than inline in the record's method bodies. A `try` in a
;; deftype/defrecord method body is compiled into a capturing AFunction that is
;; allocated on every call (even when no exception occurs); the same `try` in a
;; top-level defn is not. These helpers each acquire the channel lock, resolve
;; the fast paths, and release the lock before returning.

(defn- has-space?
  [buf]
  (and buf (not (buffer-protocol/full? buf))))

(defn- has-items?
  [buf]
  (and buf (> (buffer-protocol/size buf) 0)))

(defn- remove-and-refill!
  "Removes the next buffered value, then moves a waiting putter's value into the
   freed space."
  [buf ^ArrayDeque puts]
  (let [val (buffer-protocol/remove! buf)]
    (when-let [putter (waiters/commit-first! puts true)]
      (buffer-protocol/add! buf (waiters/get-value putter)))
    val))

(defn- put-outcome!
  "Phase 1 for put!: returns :closed, :rendezvous, :added, or [:block commit waiter]."
  [^ReentrantLock lock ^AtomicBoolean closed ^ArrayDeque takes ^ArrayDeque puts buf value]
  (try
    (.lock lock)
    (cond
      (.get closed) :closed
      (waiters/commit-first! takes value) :rendezvous
      (has-space? buf)
      (do (buffer-protocol/add! buf value) :added)
      :else
      (let [commit (waiters/new-commit)
            waiter (waiters/->PutWaiter commit value)]
        (.add puts waiter)
        [:block commit waiter]))
    (finally
      (.unlock lock))))

(defn- take-outcome!
  "Phase 1 for take!: returns the taken value, nil on EOF, or a
   waiters/Blocked when the caller must park."
  [^ReentrantLock lock ^AtomicBoolean closed buf ^ArrayDeque takes ^ArrayDeque puts]
  (try
    (.lock lock)
    (if (has-items? buf)
      (remove-and-refill! buf puts)
      ;; Only an unbuffered channel can have a putter waiting here
      (if-let [putter (waiters/commit-first! puts true)]
        (waiters/get-value putter)
        (if (.get closed)
          nil
          (let [commit (waiters/new-commit)
                waiter (waiters/->TakeWaiter commit)]
            (.add takes waiter)
            (waiters/->Blocked commit waiter)))))
    (finally
      (.unlock lock))))

(defn- try-nonblock-take-outcome!
  "Non-blocking take for select!: returns [ch :take val], [ch :take nil], or :pending."
  [ch ^ReentrantLock lock ^AtomicBoolean closed buf ^ArrayDeque puts]
  (try
    (.lock lock)
    (if (has-items? buf)
      [ch :take (remove-and-refill! buf puts)]
      (if-let [putter (waiters/commit-first! puts true)]
        [ch :take (waiters/get-value putter)]
        (if (.get closed)
          [ch :take nil]
          :csp-clj.channels.waiters/pending)))
    (finally
      (.unlock lock))))

(defn- try-nonblock-put-outcome!
  "Non-blocking put for select!: returns [ch :put true], [ch :put false], or :pending."
  [ch ^ReentrantLock lock ^AtomicBoolean closed buf ^ArrayDeque takes value]
  (when (nil? value)
    (throw (IllegalArgumentException. "Cannot put nil on channel")))
  (try
    (.lock lock)
    (if (.get closed)
      [ch :put false]
      (if (waiters/commit-first! takes value)
        [ch :put true]
        (if (has-space? buf)
          (do (buffer-protocol/add! buf value) [ch :put true])
          :csp-clj.channels.waiters/pending)))
    (finally
      (.unlock lock))))

(defn- wait-outcome!
  "Registers an Alts waiter: matches a partner, takes/puts to the buffer, or
   enqueues the waiter."
  [^ReentrantLock lock ^AtomicBoolean closed buf ^ArrayDeque takes ^ArrayDeque puts waiter]
  (.lock lock)
  (try
    (if (instance? csp_clj.channels.waiters.AltsTakeWaiter waiter)
      ;; AltsTakeWaiter: try the buffer, then a waiting putter
      (if (has-items? buf)
        ;; Lazy value extraction: only remove from buffer on successful commit
        (when (waiters/try-commit-with! waiter buffer-protocol/remove! buf)
          ;; Success: refill buffer from waiting putters
          (when-let [putter (waiters/commit-first! puts true)]
            (buffer-protocol/add! buf (waiters/get-value putter))))
        (when-not (waiters/match-putter! puts waiter)
          (if (.get closed)
            (waiters/try-commit! waiter waiters/EOF)
            (.add takes waiter))))
      ;; AltsPutWaiter: try to put to buffer or handoff
      (if (.get closed)
        (waiters/try-commit! waiter waiters/PUT_FAIL)
        (if (waiters/match-taker! takes waiter)
          true
          (if (has-space? buf)
            ;; Buffer has space: try to commit then add to buffer
            (if (waiters/try-commit! waiter true)
              (buffer-protocol/add! buf (waiters/get-value waiter))
              nil)
            ;; No space: enqueue in puts
            (.add puts waiter)))))
    (finally
      (.unlock lock))))

(defn- close-outcome!
  "Idempotently closes the channel and wakes all blocked takers/putters."
  [^ReentrantLock lock ^AtomicBoolean closed ^ArrayDeque takes ^ArrayDeque puts]
  (.lock lock)
  (try
    (when-not (.get closed)
      (.set closed true)
      ;; Complete all blocked takers with EOF
      (waiters/commit-all! takes waiters/EOF)
      ;; Fail all blocked putters
      (waiters/commit-all! puts waiters/PUT_FAIL))
    (finally
      (.unlock lock)))
  nil)

(defn- cancel-outcome!
  "Removes a waiter from the takes/puts queues. Returns true if removed."
  [^ReentrantLock lock ^ArrayDeque takes ^ArrayDeque puts waiter]
  (.lock lock)
  (try
    (or (.remove takes waiter)
        (.remove puts waiter))
    (finally
      (.unlock lock))))

(defrecord QueuedChannel [^ReentrantLock lock
                          buf
                          ^ArrayDeque takes
                          ^ArrayDeque puts
                          ^AtomicBoolean closed]
  channel-protocol/Channel

  (put! [this value]
    ;; Indefinite put: delegate to the timeout arity with no timeout so the
    ;; two arities can never drift apart.
    (channel-protocol/put! this value nil))

  (put! [this value timeout-ms]
    (when (nil? value)
      (throw (IllegalArgumentException. "Cannot put nil on channel")))

    (if (.get closed)
      false
      (let [outcome (put-outcome! lock closed takes puts buf value)]
        (if (vector? outcome)
          (let [[_ commit waiter] outcome
                ^csp_clj.channels.waiters.Commit commit commit
                state (waiters/get-state commit)]
            (if-not (nil? state)
              state
              (let [res (waiters/park-and-wait commit timeout-ms)]
                (cond
                  (identical? res waiters/TIMEOUT)
                  (do
                    (selectable-protocol/cancel-wait! this waiter)
                    :timeout)

                  (identical? res waiters/INTERRUPTED)
                  (do
                    (selectable-protocol/cancel-wait! this waiter)
                    false)

                  :else res))))
          (case outcome
            :closed false
            :rendezvous true
            :added true)))))

  (take! [this]
    ;; Indefinite take: delegate to the timeout arity with no timeout so the
    ;; two arities can never drift apart.
    (channel-protocol/take! this nil))

  (take! [this timeout-ms]
    (let [outcome (take-outcome! lock closed buf takes puts)]
      (if (instance? csp_clj.channels.waiters.Blocked outcome)
        (let [^csp_clj.channels.waiters.Blocked blocked outcome
              ^csp_clj.channels.waiters.Commit commit (:commit blocked)
              waiter (:waiter blocked)
              state (waiters/get-state commit)
              final-state (if-not (nil? state)
                            state
                            (waiters/park-and-wait commit timeout-ms))]
          (cond
            (identical? final-state waiters/TIMEOUT)
            (do
              (selectable-protocol/cancel-wait! this waiter)
              :timeout)

            (identical? final-state waiters/INTERRUPTED)
            (do
              (selectable-protocol/cancel-wait! this waiter)
              nil)

            (identical? final-state waiters/EOF) nil
            :else final-state))
        outcome)))

  (close! [_]
    (close-outcome! lock closed takes puts))

  (closed? [_]
    (.get closed))

  selectable-protocol/Selectable

  ;; Non-blocking attempt for select! operations
  (try-nonblock! [this op value]
    (if (= op :take)
      (try-nonblock-take-outcome! this lock closed buf puts)
      (try-nonblock-put-outcome! this lock closed buf takes value)))

  ;; Register waiter for select! operation
  (wait! [_ waiter]
    ;; Skip the lock if the alts commit is already fulfilled (an earlier
    ;; wait! in the select! slow path matched a partner). The commit can also
    ;; complete after this check; the matching helpers handle that case.
    (when (nil? (waiters/get-state (waiters/get-commit waiter)))
      (wait-outcome! lock closed buf takes puts waiter)))

  ;; Remove waiter from queue (timeout or interrupt handling)
  (cancel-wait! [_ waiter]
    (cancel-outcome! lock takes puts waiter)))

(defn create
  "Creates a channel around buf, or an unbuffered channel when buf is nil."
  [buf]
  (->QueuedChannel (ReentrantLock.)
                   buf
                   (ArrayDeque.)
                   (ArrayDeque.)
                   (AtomicBoolean. false)))
