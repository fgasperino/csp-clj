(ns csp-clj.buffers
  "Buffer factory functions for csp-clj channels.
   
   This namespace provides functions to create buffer instances that
   can be passed to channel creation functions.
   
   Key Concepts for New Developers:
   - Buffers provide storage for channel values
   - Fixed buffers block puts when full
   - Dropping and sliding buffers never block puts; they discard values
   - Buffers are not thread-safe by design (channels handle synchronization)
   
   Currently supported buffer types:
   - FixedBuffer: FIFO queue with fixed capacity
   - DroppingBuffer: discards new values when at capacity
   - SlidingBuffer: discards the oldest value when at capacity
   
   Most users should use csp-clj.core/fixed-buffer instead of this
   namespace directly."
  (:require
   [csp-clj.buffers.fixed :as fixed]
   [csp-clj.buffers.dropping :as dropping]
   [csp-clj.buffers.sliding :as sliding]))

(set! *warn-on-reflection* true)

(def fixed-buffer
  "Creates a fixed-size buffer for use with channels.
   
   Parameters:
     - capacity: positive integer for buffer size
   
   Returns:
     A buffer implementing csp-clj.protocols.buffer/Buffer
   
   Example:
     (fixed-buffer 10)
     => #csp_clj.buffers.fixed.FixedBuffer{...}
   
   See also: csp-clj.buffers.fixed/create"
  fixed/create)

(def dropping-buffer
  "Creates a buffer that discards new values when at capacity. Puts to a
   channel using it never block, and return true even if the value is dropped.

   Parameters:
     - capacity: positive integer for buffer size

   See also: csp-clj.buffers.dropping/create"
  dropping/create)

(def sliding-buffer
  "Creates a buffer that discards the oldest value when at capacity. Puts to a
   channel using it never block.

   Parameters:
     - capacity: positive integer for buffer size

   See also: csp-clj.buffers.sliding/create"
  sliding/create)
