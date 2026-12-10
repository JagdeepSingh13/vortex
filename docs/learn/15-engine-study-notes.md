# Engine study notes

These are Jagdeep's own notes from building the matching engine, written while following the tutorial. Until 2026-12-10 they lived in `engine/readme.md`; they moved here so the engine's README can be a map of the code (ADR 0019). The notes below are unchanged; comments added on the move are marked *(note added on the move)*.

Where each topic lives in the code today:

| Topic | File |
|---|---|
| Zero allocation, memory pool | [`engine/src/core/memory_pool.h`](../../engine/src/core/memory_pool.h) |
| SPSC queue | [`engine/src/core/spsc_queue.h`](../../engine/src/core/spsc_queue.h) |
| Clocks | [`engine/src/core/clock.h`](../../engine/src/core/clock.h) |
| Orders and price levels | [`engine/src/matching/order.h`](../../engine/src/matching/order.h), [`level.h`](../../engine/src/matching/level.h) |
| Order book, PMR maps | [`engine/src/matching/order_book.h`](../../engine/src/matching/order_book.h) |

#### why not using `new` keyword:

#### zero allocation infrastructure

- we need to find empty place in heap
- take a lock as heap is shared memory
- if space found, takes 30-500ns
- else have to make a sys call, which takes longer
- this also leads to fragmentation of memory, as there are gaps in between filled spaces

The project performs heap allocations during initialization, then avoids per-order heap allocation during normal matching.

#### memory system

- in memory of system we need:
  - O(1) allocation
  - O(1) de-allocation
  - no call to malloc or free
  - cache aligned returns

- it is single threaded
- it has no auto growth, when the memory reaches max.
- we are using every block of same size, so no fragmentation

- we make the list -> intrusive
  - we overide the next ptr. with values when we allocate a slot
  - when we deallocate, head->slotNo->prev. empty slot
- allocation and de-allocation happens at front
- a Slot can be a FreeNode(stores next ptr.) or the object of that Order

#### spsc queue

- we need a queue where producer and consumer never block each other
- also they never call into kernel and never touch the heap (new)

- ring buffer:
  - when we push(write) -> tail advances and start on pop(read)
  - where tail reaches end it comes to starting pos. (wrap around)
- hence producer and consumer do not overlap with each other

- push()
  - tail is only writer in producer so relaxed in push
  - The consumer updates head after removing an item. The producer needs to know whether space has become available.
    Acquire ensures it sees the consumer's latest release update.
- think of acquire as -> now i can safely read
- pop()
  - tail is acquire -> The release-acquire pair guarantees that the consumer never reads uninitialized data.

- not using mpmc:
  - as in case of multiple producer pushing at same time we need lock/mutex (makes slow)
  - or contention loop

#### clocks

- we need two clocks

- can't use wall clock:
  - can be moved backwards (matching engine breaks)
  - is not deterministic (for replays)

- Logical time -> used in sequencer, matching engine(single threaded)
- Real time -> impl using chrono, used by tcp gw, heartbeat supervisor

#### order

- we have a price level
- this is a FIFO queue where the order are stored acc. to time
- when order comes check price and then put in that price level according to TS

- for a order we need:
  - O{1} insert
  - O(1) pop at tail
  - O(1) remove at any place (for cancel order)
- so we use intrusive linked list

#### crossed order book

- if best bid is > best ask then the order-book is crossed
- we have to resolve it such that best bid <= best ask

#### order book

- we need a map to store OrderId:OrderRecord (has Order and its status)
  this is needed to quickly get where a order is from its id

- Monotonic buffer
  - we need a mapping from Price:Level
  - but map<> touches the heap, we don't want that

- so, we use PMR (polymorphic memory resource)
  we can control this region instead of global heap
  so the map always uses that memory
- std::pmr::map

- monotonic buffer resource -> simple pmr
  it just moves on a memory with a fixed offset
  but, does not erase or free up that space, till we clear the whole

- map, multi-map are red-black trees so we use direct \*128 for bytes
  but unordered_map is hash-table so we use different format

*(note added on the move)* The clocks section mentions the TCP gateway and heartbeat supervisor as users of real time. Both were removed in M5 (ADR 0015). Today wall-clock time is read once per request in `ExchangeCore` and stamped on every event as `event_time_ns` (ADR 0009); the order book itself still only sees logical time.

## Check yourself

1. Why does the engine allocate all its memory at start-up instead of calling `new` per order? What would a single `malloc` on the matching thread risk?
2. In the memory pool, where is the "next free slot" pointer stored while a slot is empty, and why does that cost no extra memory?
3. In the SPSC queue, why is a relaxed load enough for the producer reading its own tail, but an acquire load needed for the head written by the consumer?
4. Why are there two clocks? What would break in the golden replay test if the book used wall-clock time?
5. Why does a price level use an intrusive linked list rather than `std::list` or `std::deque`? Which operation needs O(1) removal from the middle?
6. A monotonic buffer never frees memory. Why does the order book put a pool resource on top of it?
