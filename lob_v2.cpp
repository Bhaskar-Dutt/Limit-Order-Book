// =============================================================================
//  lob_v2.cpp : a limit order book + matching engine, written three times,
//               plus a two-thread pipeline around the fastest one.
//
//    MapBook   : the textbook version    (std::map + std::list + unordered_map)
//    FastBook  : the low-latency version (flat array + intrusive lists + pool)
//    TurboBook : FastBook with the remaining waste removed        (section 4)
//    SpscQueue : a lock-free queue carrying orders from a "gateway" thread
//                to the matching thread                           (section 5)
//
//  All three books follow exactly the same trading rules. The benchmark replays
//  one stream of orders through each, proves they produce identical trades, and
//  reports how fast each one was. It then feeds the fastest book from a second
//  thread at fixed arrival rates and reports how long messages had to wait.
//
//  Build :  g++ -O2 -std=c++17 -pthread lob_v2.cpp -o lob_v2
//  Run   :  ./lob_v2              demo + benchmarks on 2,000,000 messages
//           ./lob_v2 10000000     choose the message count yourself
//
//  Reading order: sections 1 -> 4, the demo in section 6, then 5 and 7.
// =============================================================================

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <list>
#include <map>
#include <random>
#include <thread>
#include <unordered_map>
#include <vector>

// Three small compiler-specific helpers. On GCC and Clang (Linux, Colab, macOS)
// they do what the comments say; elsewhere they quietly do nothing.
#if defined(__GNUC__)
#define LOB_NOINLINE    __attribute__((noinline))       // "keep this function out of its caller"
#define LOB_PREFETCH(p) __builtin_prefetch((p), 1)      // "start loading this memory, I will write to it"
#else
#define LOB_NOINLINE
#define LOB_PREFETCH(p) ((void)0)
#endif
#if defined(__x86_64__) || defined(__i386__)
#include <immintrin.h>
inline void spin_pause() { _mm_pause(); }               // tells the CPU "I am only waiting in a loop"
#else
inline void spin_pause() {}
#endif

// =============================================================================
// 1. VOCABULARY
// =============================================================================
//
// Prices are integers counted in TICKS (the smallest allowed price step), never
// doubles. If the tick is 0.05 rupees, a price of 101.35 is stored as 2027.
// Two reasons: integer compares are exact (0.1 + 0.2 != 0.3 in floating point,
// which is fatal when "same price" decides who trades first), and an integer
// price can be used directly as an array index, which FastBook relies on.

using Price   = int32_t;
using Qty     = uint32_t;
using OrderId = uint32_t;   // assumed unique; a real exchange assigns these itself

enum class Side : uint8_t { Buy, Sell };

constexpr Price NO_BID = -1;          // "there are no buy orders in the book"
constexpr Price NO_ASK = INT32_MAX;   // "there are no sell orders in the book"

// Every time two orders trade, the book calls on_trade(). A real system would
// publish this to the market-data feed and to both traders. We only count, and
// fold every trade into a running checksum so that two engines can be compared
// trade-for-trade without storing millions of records.
//
// "Maker" = the order that was already resting in the book.
// "Taker" = the incoming order that hit it.
// The trade always happens at the MAKER's price.
struct TradeSink {
    uint64_t count = 0, volume = 0, checksum = 0;
    bool print = false;

    void on_trade(OrderId maker, OrderId taker, Price px, Qty qty) {
        ++count;
        volume += qty;
        for (uint64_t field : {uint64_t(maker), uint64_t(taker), uint64_t(px), uint64_t(qty)})
            checksum = (checksum ^ field) * 1099511628211ULL;   // FNV-1a mixing step
        if (print)
            std::printf("    TRADE  %3u @ %d   (resting order #%u, incoming order #%u)\n",
                        qty, px, maker, taker);
    }
};

// =============================================================================
// 2. MapBook : the textbook version
// =============================================================================
//
// Three containers, one per question the engine must answer:
//
//   "What is the best price?"          -> std::map sorted by price. begin() is
//                                         the best level. O(log L) to insert a
//                                         new price level, L = number of levels.
//   "Who is first in line at a price?" -> std::list at each level, oldest first.
//   "Where is order #id?" (for cancel) -> unordered_map from id to a list
//                                         iterator, so a cancel is O(1) and does
//                                         not have to search the queue.
//
// This is correct and easy to read. It is slow for one reason: every node of a
// map, a list and an unordered_map is a separate heap allocation, scattered
// around memory. Walking them means cache miss after cache miss.

class MapBook {
    struct Order { OrderId id; Qty qty; };
    using Queue = std::list<Order>;

    std::map<Price, Queue, std::greater<Price>> bids_;   // highest price first
    std::map<Price, Queue>                      asks_;   // lowest price first

    struct Handle { Side side; Price price; Queue::iterator pos; };
    std::unordered_map<OrderId, Handle> index_;

    // Match an incoming order against the opposite side of the book.
    // `crosses(p)` answers "is resting price p acceptable to the incoming order?"
    // Returns whatever quantity is left unfilled.
    template <class BookSide, class Crosses>
    Qty match(BookSide& book, OrderId taker, Qty qty, Crosses crosses) {
        while (qty > 0 && !book.empty()) {
            auto level = book.begin();              // best price on the other side
            if (!crosses(level->first)) break;      // best price isn't good enough: stop
            Queue& queue = level->second;
            while (qty > 0 && !queue.empty()) {
                Order& maker = queue.front();       // oldest order at this price goes first
                Qty fill = std::min(qty, maker.qty);
                sink.on_trade(maker.id, taker, level->first, fill);
                maker.qty -= fill;
                qty       -= fill;
                if (maker.qty == 0) {               // resting order fully filled: remove it
                    index_.erase(maker.id);
                    queue.pop_front();
                }
            }
            if (queue.empty()) book.erase(level);   // price level used up: remove it
        }
        return qty;
    }

    // Put the unfilled remainder into the book, at the BACK of its price queue.
    template <class BookSide>
    void rest(BookSide& book, OrderId id, Side side, Price px, Qty qty) {
        Queue& queue = book[px];                    // creates the level if it's new
        queue.push_back({id, qty});
        index_[id] = {side, px, std::prev(queue.end())};
    }

public:
    TradeSink sink;

    MapBook(Price /*num_ticks*/, size_t expected_orders) { index_.reserve(expected_orders); }

    // A limit order: "buy/sell up to qty, at price px or better".
    //   Step 1: trade against the other side for as long as prices cross.
    //   Step 2: whatever is left rests in the book (unless ioc, where it is dropped).
    // ioc = "immediate or cancel".
    void limit(OrderId id, Side side, Price px, Qty qty, bool ioc = false) {
        if (side == Side::Buy) {
            qty = match(asks_, id, qty, [px](Price ask) { return ask <= px; });
            if (qty > 0 && !ioc) rest(bids_, id, side, px, qty);
        } else {
            qty = match(bids_, id, qty, [px](Price bid) { return bid >= px; });
            if (qty > 0 && !ioc) rest(asks_, id, side, px, qty);
        }
    }

    // A market order: "trade now at whatever price is available".
    // It is just an IOC limit order with the most generous possible price.
    void market(OrderId id, Side side, Qty qty) {
        limit(id, side, side == Side::Buy ? INT32_MAX : INT32_MIN, qty, true);
    }

    // Cancel a resting order. Returns false if the id is unknown, which happens
    // in real life whenever the order was filled just before the cancel arrived.
    bool cancel(OrderId id) {
        auto found = index_.find(id);
        if (found == index_.end()) return false;
        Handle h = found->second;
        if (h.side == Side::Buy) {
            auto level = bids_.find(h.price);
            level->second.erase(h.pos);
            if (level->second.empty()) bids_.erase(level);
        } else {
            auto level = asks_.find(h.price);
            level->second.erase(h.pos);
            if (level->second.empty()) asks_.erase(level);
        }
        index_.erase(found);
        return true;
    }

    void   hint(OrderId) const {}   // nothing useful to prefetch here; see TurboBook
    Price  best_bid()    const { return bids_.empty() ? NO_BID : bids_.begin()->first; }
    Price  best_ask()    const { return asks_.empty() ? NO_ASK : asks_.begin()->first; }
    size_t live_orders() const { return index_.size(); }
};

// =============================================================================
// 3. FastBook : the low-latency version
// =============================================================================
//
// Same rules, same public interface. Four changes, each removing a specific cost:
//
//  (a) PRICE LEVELS LIVE IN A FLAT ARRAY indexed by price.
//      levels_[px] is one array lookup instead of a walk down a red-black tree.
//      Cost: prices must fit in [0, num_ticks). Real exchanges do have a
//      bounded price band per instrument per day, so this is a fair assumption.
//
//      One array serves both sides. A book is never "crossed" (best bid is
//      always below best ask), so any price holds bids or asks, never both.
//
//  (b) ORDERS LIVE IN ONE PRE-ALLOCATED POOL (a std::vector<Order>).
//      No malloc/free while trading. A freed slot goes onto a free list and
//      is reused by the next order, so the hot slots stay in the CPU cache.
//
//  (c) THE FIFO QUEUE IS AN INTRUSIVE LIST.
//      The prev/next links are stored inside the Order itself, as 32-bit pool
//      indices. Compared to std::list<Order> there is no separate node, and
//      indices are half the size of pointers and stay valid if the pool grows.
//
//  (d) ORDER LOOKUP IS A PLAIN ARRAY: slot_of_[id] -> pool slot.
//      No hashing. This works because ids are handed out as 1, 2, 3, ...
//      If your ids were arbitrary numbers you would use an open-addressing
//      hash table here instead.
//
// We also keep best_bid_ and best_ask_ as two integers, so "what is the best
// price?" costs nothing. When the best level empties we step to the next
// non-empty price. That scan is short in practice because real books are dense
// near the top; replacing it with a bitmap is one of the suggested extensions.

class FastBook {
    static constexpr uint32_t NIL = 0xFFFFFFFFu;   // "no slot", the null of pool indices

    struct Order {            // 24 bytes: two and a half orders fit in one 64-byte cache line
        uint32_t prev, next;  // neighbours in this price's queue (next doubles as the free-list link)
        OrderId  id;
        Qty      qty;
        Price    price;
        Side     side;
    };
    struct Level {            // 8 bytes: eight price levels per cache line
        uint32_t head = NIL;  // oldest order = first to trade
        uint32_t tail = NIL;  // newest order = where new arrivals join
    };

    Price                 num_ticks_;
    std::vector<Level>    levels_;     // (a) indexed by price
    std::vector<Order>    pool_;       // (b) every order, resting or free
    std::vector<uint32_t> slot_of_;    // (d) order id -> pool slot, NIL if not resting
    uint32_t              free_head_ = NIL;
    Price                 best_bid_  = NO_BID;   // -1 when there are no bids
    Price                 best_ask_;             // num_ticks_ when there are no asks
    size_t                live_      = 0;

    // ---- pool -------------------------------------------------------------
    uint32_t acquire() {
        if (free_head_ == NIL) {                 // pool exhausted: grow (never happens if pre-sized well)
            pool_.emplace_back();
            return uint32_t(pool_.size() - 1);
        }
        uint32_t slot = free_head_;
        free_head_ = pool_[slot].next;
        return slot;
    }
    void release(uint32_t slot) {
        slot_of_[pool_[slot].id] = NIL;
        pool_[slot].next = free_head_;           // push onto the free list
        free_head_ = slot;
        --live_;
    }

    // ---- intrusive doubly linked list --------------------------------------
    // Remove one order from its queue in O(1), wherever it sits in the queue.
    void unlink(Level& level, uint32_t slot) {
        Order& o = pool_[slot];
        if (o.prev != NIL) pool_[o.prev].next = o.next; else level.head = o.next;
        if (o.next != NIL) pool_[o.next].prev = o.prev; else level.tail = o.prev;
    }

    // ---- matching -----------------------------------------------------------
    // Trade the incoming order against the queue at one price, oldest first.
    Qty fill_level(Price px, OrderId taker, Qty qty) {
        Level& level = levels_[px];
        while (qty > 0 && level.head != NIL) {
            uint32_t slot  = level.head;
            Order&   maker = pool_[slot];
            Qty fill = std::min(qty, maker.qty);
            sink.on_trade(maker.id, taker, px, fill);
            maker.qty -= fill;
            qty       -= fill;
            if (maker.qty == 0) { unlink(level, slot); release(slot); }
        }
        return qty;
    }

    void rest(OrderId id, Side side, Price px, Qty qty) {
        uint32_t slot  = acquire();
        Level&   level = levels_[px];
        pool_[slot] = {level.tail, NIL, id, qty, px, side};          // join at the back
        if (level.tail != NIL) pool_[level.tail].next = slot; else level.head = slot;
        level.tail = slot;
        if (id >= slot_of_.size()) slot_of_.resize(std::max<size_t>(id + 1, slot_of_.size() * 2), NIL);
        slot_of_[id] = slot;
        ++live_;
    }

    // Move the best price to the next level that still has orders.
    void next_ask() { do ++best_ask_; while (best_ask_ < num_ticks_ && levels_[best_ask_].head == NIL); }
    void next_bid() { do --best_bid_; while (best_bid_ >= 0         && levels_[best_bid_].head == NIL); }

public:
    TradeSink sink;

    FastBook(Price num_ticks, size_t expected_orders)
        : num_ticks_(num_ticks), levels_(num_ticks), slot_of_(expected_orders + 1, NIL),
          best_ask_(num_ticks) {
        pool_.reserve(expected_orders);          // all memory is claimed here, before trading starts
    }

    void limit(OrderId id, Side side, Price px, Qty qty, bool ioc = false) {
        if (px < 0 || px >= num_ticks_ || qty == 0) return;   // reject: outside the price band

        if (side == Side::Buy) {
            // If there are no asks, best_ask_ == num_ticks_ > px, so the loop ends by itself.
            while (qty > 0 && best_ask_ <= px) {
                qty = fill_level(best_ask_, id, qty);
                if (levels_[best_ask_].head == NIL) next_ask();
            }
            if (qty > 0 && !ioc) {
                rest(id, side, px, qty);
                if (px > best_bid_) best_bid_ = px;           // we may be the new best bid
            }
        } else {
            // If there are no bids, best_bid_ == -1 < px, so the loop ends by itself.
            while (qty > 0 && best_bid_ >= px) {
                qty = fill_level(best_bid_, id, qty);
                if (levels_[best_bid_].head == NIL) next_bid();
            }
            if (qty > 0 && !ioc) {
                rest(id, side, px, qty);
                if (px < best_ask_) best_ask_ = px;           // we may be the new best ask
            }
        }
    }

    void market(OrderId id, Side side, Qty qty) {
        limit(id, side, side == Side::Buy ? num_ticks_ - 1 : 0, qty, true);
    }

    bool cancel(OrderId id) {
        if (id >= slot_of_.size() || slot_of_[id] == NIL) return false;
        uint32_t slot = slot_of_[id];
        Price px   = pool_[slot].price;
        Side  side = pool_[slot].side;
        Level& level = levels_[px];
        unlink(level, slot);
        release(slot);
        if (level.head == NIL) {                              // we emptied the level...
            if      (side == Side::Buy  && px == best_bid_) next_bid();   // ...and it was the best bid
            else if (side == Side::Sell && px == best_ask_) next_ask();   // ...or the best ask
        }
        return true;
    }

    void   hint(OrderId) const {}   // not implemented for this book; see TurboBook
    Price  best_bid()    const { return best_bid_; }
    Price  best_ask()    const { return best_ask_ == num_ticks_ ? NO_ASK : best_ask_; }
    size_t live_orders() const { return live_; }

    // Total quantity resting at one price (walks the queue; for display only).
    Qty volume_at(Price px) const {
        Qty total = 0;
        for (uint32_t s = levels_[px].head; s != NIL; s = pool_[s].next) total += pool_[s].qty;
        return total;
    }

    // Print the top `depth` levels on each side, asks above bids, like a trading screen.
    void print(int depth = 5) const {
        std::vector<Price> asks;
        for (Price p = best_ask_; p < num_ticks_ && int(asks.size()) < depth; ++p)
            if (levels_[p].head != NIL) asks.push_back(p);
        std::printf("      BID qty | price | ASK qty\n");
        for (auto p = asks.rbegin(); p != asks.rend(); ++p)
            std::printf("              | %5d | %u\n", *p, volume_at(*p));
        int shown = 0;
        for (Price p = best_bid_; p >= 0 && shown < depth; --p)
            if (levels_[p].head != NIL) { std::printf("      %7u | %5d |\n", volume_at(p), p); ++shown; }
        std::printf("\n");
    }
};

// =============================================================================
// 4. TurboBook : where the remaining time went, and how to get it back
// =============================================================================
//
// Profiling FastBook with a simulator (valgrind --tool=cachegrind --branch-sim=yes)
// showed that one message costs about 106 machine instructions and about 1.3
// mispredicted branches. Cache misses, the big cost in MapBook, were no longer
// the main problem. So the changes here are about doing less and guessing less:
// the same simulator gives TurboBook about 91 instructions and 1.1 mispredictions.
//
//  (a) THE ORDER ID IS THE ARRAY INDEX: orders_[id] is the order.
//      FastBook looked up slot_of_[id] and then the pool slot: two lookups, plus
//      a free list to maintain. Here there is one array and no free list, and an
//      Order shrinks from 24 to 16 bytes, so exactly four fit in a cache line.
//      Cost: memory grows by 16 bytes for every order id ever used, even after
//      that order is gone (FastBook grew by 4 bytes per id, plus 24 per order
//      alive at once). Id 0 is reserved to mean "none", so ids must start at 1.
//
//  (b) ONE CODE PATH FOR BUYS AND SELLS.
//      FastBook had `if (side == Buy) {...} else {...}`. Buys and sells arrive in
//      random order, so the CPU guesses that branch wrong about half the time
//      and each wrong guess wastes roughly 15 to 20 cycles. Here the two best
//      prices sit in an array, best_[0] = best bid and best_[1] = best ask, and
//      a sign (+1 for a buy, -1 for a sell) turns both sides' comparisons into
//      the same arithmetic. There is no branch on the side at all.
//
//  (c) THE COMMON CASE IS SHORT.
//      Most orders do not trade on arrival; they just join a queue. The
//      matching loop is moved into its own function (LOB_NOINLINE), so the
//      code the CPU runs for the common case stays small and straight.
//
//  (d) LOOK-AHEAD PREFETCH.
//      When messages are waiting in a queue, the engine can already see the id
//      it will handle a few messages from now. hint(id) asks the CPU to start
//      loading that order's memory, so it has arrived by the time it is needed.
//      hint() contains no branch: a version with an `if` in it gained nothing
//      when measured, because the `if` itself was mispredicted.
//
// Orders are assumed to have unique ids, as in the other two books.

class TurboBook {
    struct Order {            // 16 bytes. The array index is the order id, so no id field.
        uint32_t prev, next;  // neighbouring order ids in this price's queue (0 = none)
        Qty      qty;         // 0 means "this id is not resting in the book"
        Price    price;
    };
    struct Level {
        uint32_t head = 0;    // oldest order id at this price = first to trade
        uint32_t tail = 0;    // newest order id at this price
    };

    Price              num_ticks_;
    std::vector<Level> levels_;    // indexed by price
    std::vector<Order> orders_;    // indexed by order id
    Price              best_[2];   // [0] = best bid (-1 if none), [1] = best ask (num_ticks_ if none)
    size_t             live_ = 0;

    // Throughout:  s = 0 for a buy, 1 for a sell;  sign = +1 for a buy, -1 for a sell.
    //
    //   sign * (px - p) >= 0   means "an order at px is willing to trade at price p":
    //        buy :  px - p >= 0   ->  px >= p   (will pay p or more)
    //        sell:  p - px >= 0   ->  px <= p   (will accept p or less)
    //
    // The "no orders" values (-1 and num_ticks_) make the test fail by themselves.

    // Move best_[s] to the next price that has orders: bids step down, asks step up.
    void advance(int s) {
        const Price step = s ? 1 : -1;
        Price p = best_[s];
        do p += step; while (uint32_t(p) < uint32_t(num_ticks_) && levels_[p].head == 0);
        best_[s] = p;     // ends at -1 or num_ticks_ if that side is now empty
    }

    // Trade the incoming order against the other side. Returns the unfilled quantity.
    LOB_NOINLINE Qty match(OrderId taker, int s, Price px, Qty qty) {
        const int opp = s ^ 1, sign = 1 - 2 * s;
        while (qty > 0 && sign * (px - best_[opp]) >= 0) {
            const Price at = best_[opp];
            Level& level = levels_[at];
            while (qty > 0 && level.head != 0) {
                const uint32_t id = level.head;          // oldest order at this price
                Order& maker = orders_[id];
                const Qty fill = std::min(qty, maker.qty);
                sink.on_trade(id, taker, at, fill);
                maker.qty -= fill;                       // reaching 0 also marks it "not resting"
                qty       -= fill;
                if (maker.qty == 0) {                    // fully filled: take it off the front
                    level.head = maker.next;
                    if (maker.next != 0) orders_[maker.next].prev = 0; else level.tail = 0;
                    --live_;
                }
            }
            if (level.head == 0) advance(opp);
        }
        return qty;
    }

    // Only reached if an id is larger than the capacity we were told to expect.
    LOB_NOINLINE void grow(OrderId id) {
        orders_.resize(std::max<size_t>(size_t(id) + 1, orders_.size() * 2));
    }

public:
    TradeSink sink;

    TurboBook(Price num_ticks, size_t expected_orders)
        : num_ticks_(num_ticks), levels_(num_ticks),
          orders_(expected_orders + 1),            // zero-filled now, so no page faults while trading
          best_{NO_BID, num_ticks} {}

    void limit(OrderId id, Side side, Price px, Qty qty, bool ioc = false) {
        // One unsigned compare covers both px < 0 and px >= num_ticks_.
        if (uint32_t(px) >= uint32_t(num_ticks_) || qty == 0 || id == 0) return;

        const int s = int(side), sign = 1 - 2 * s;
        if (sign * (px - best_[s ^ 1]) >= 0)       // would trade against the other side's best price
            qty = match(id, s, px, qty);
        if (qty == 0 || ioc) return;

        // The common case: join the back of the queue at px.
        if (id >= orders_.size()) grow(id);
        Level& level = levels_[px];
        orders_[id] = {level.tail, 0, qty, px};
        if (level.tail != 0) orders_[level.tail].next = id; else level.head = id;
        level.tail = id;
        ++live_;
        if (sign * (px - best_[s]) > 0) best_[s] = px;     // strictly better than our side's best
    }

    void market(OrderId id, Side side, Qty qty) {
        limit(id, side, side == Side::Buy ? num_ticks_ - 1 : 0, qty, true);
    }

    bool cancel(OrderId id) {
        if (id >= orders_.size()) return false;
        Order& o = orders_[id];
        if (o.qty == 0) return false;              // unknown, already filled or already cancelled
        const Price px = o.price;
        Level& level = levels_[px];
        if (o.prev != 0) orders_[o.prev].next = o.next; else level.head = o.next;
        if (o.next != 0) orders_[o.next].prev = o.prev; else level.tail = o.prev;
        o.qty = 0;
        --live_;
        if (level.head == 0) {                     // we emptied the level; was it a best price?
            // No side is stored: a price can hold bids or asks but never both,
            // so comparing with the two best prices tells us which side it was.
            if      (px == best_[0]) advance(0);
            else if (px == best_[1]) advance(1);
        }
        return true;
    }

    // "I will touch order `id` soon." The ?: compiles to a conditional move, not a branch.
    void hint(OrderId id) const {
        LOB_PREFETCH(orders_.data() + (id < orders_.size() ? id : 0));
    }

    Price  best_bid()    const { return best_[0]; }
    Price  best_ask()    const { return best_[1] == num_ticks_ ? NO_ASK : best_[1]; }
    size_t live_orders() const { return live_; }

    // Total quantity resting at one price (walks the queue; for display only).
    Qty volume_at(Price px) const {
        Qty total = 0;
        for (uint32_t id = levels_[px].head; id != 0; id = orders_[id].next) total += orders_[id].qty;
        return total;
    }

    // Print the top `depth` levels on each side, asks above bids, like a trading screen.
    void print(int depth = 5) const {
        std::vector<Price> asks;
        for (Price p = best_[1]; p < num_ticks_ && int(asks.size()) < depth; ++p)
            if (levels_[p].head != 0) asks.push_back(p);
        std::printf("      BID qty | price | ASK qty\n");
        for (auto p = asks.rbegin(); p != asks.rend(); ++p)
            std::printf("              | %5d | %u\n", *p, volume_at(*p));
        int shown = 0;
        for (Price p = best_[0]; p >= 0 && shown < depth; --p)
            if (levels_[p].head != 0) { std::printf("      %7u | %5d |\n", volume_at(p), p); ++shown; }
        std::printf("\n");
    }
};

// =============================================================================
// 5. SpscQueue : handing messages from one thread to another without a lock
// =============================================================================
//
// In a real exchange the matching thread does not read the network. A gateway
// thread receives and checks orders, then passes them on through a queue:
//
//     gateway thread --push()--> [ ring buffer ] --peek()/consume()--> matching thread
//
// "SPSC" = single producer, single consumer: exactly one thread pushes and
// exactly one thread pops. That restriction is what lets it work without a lock:
// tail_ is written only by the producer and head_ only by the consumer, and each
// reads the other's counter just to learn how far the other side has got.
//
// Three details matter for speed:
//   - tail_ and head_ sit on separate cache lines (alignas(64)). Otherwise every
//     push would knock the consumer's cache line out ("false sharing").
//   - Each side keeps a private copy of the other side's counter (head_seen_,
//     tail_seen_) and re-reads the shared one only when its copy says "full" or
//     "empty". Most calls therefore never read the other thread's counter.
//   - The consumer takes items in runs: peek() returns a pointer to everything
//     that is ready and consume(n) releases n of them with a single write.

template <class T>
class SpscQueue {
    static size_t round_up_pow2(size_t n) { size_t p = 1; while (p < n) p <<= 1; return p; }

    const size_t   cap_;                        // a power of two, so "& mask_" replaces "% cap_"
    const size_t   mask_;
    std::vector<T> buf_;

    alignas(64) std::atomic<size_t> tail_{0};   // items ever pushed; written by the producer only
    size_t                          head_seen_ = 0;   // producer's private copy of head_
    alignas(64) std::atomic<size_t> head_{0};   // items ever consumed; written by the consumer only
    size_t                          tail_seen_ = 0;   // consumer's private copy of tail_

public:
    explicit SpscQueue(size_t capacity)
        : cap_(round_up_pow2(capacity)), mask_(cap_ - 1), buf_(cap_) {}

    // Producer thread only. Adds `count` items, or none and returns false if they do
    // not all fit. The whole burst is published with ONE write to tail_, so the
    // consumer's cache line is disturbed once per burst and not once per item.
    bool push(const T* items, size_t count) {
        const size_t t = tail_.load(std::memory_order_relaxed);     // our own counter
        if (cap_ - (t - head_seen_) < count) {                      // looks too full: check for real
            head_seen_ = head_.load(std::memory_order_acquire);
            if (cap_ - (t - head_seen_) < count) return false;
        }
        for (size_t i = 0; i < count; ++i) buf_[(t + i) & mask_] = items[i];
        tail_.store(t + count, std::memory_order_release);   // publish: the consumer may now read them
        return true;
    }

    // Consumer thread only. Points `first` at the items that are ready and returns
    // how many there are in one unbroken run (a run stops at the end of the ring).
    size_t peek(const T*& first) {
        const size_t h = head_.load(std::memory_order_relaxed);     // our own counter
        if (h == tail_seen_) {                                      // looks empty: check for real
            tail_seen_ = tail_.load(std::memory_order_acquire);
            if (h == tail_seen_) return 0;
        }
        first = &buf_[h & mask_];
        return std::min(tail_seen_ - h, cap_ - (h & mask_));
    }

    // Consumer thread only. Hand the first n peeked slots back to the producer.
    void consume(size_t n) {
        head_.store(head_.load(std::memory_order_relaxed) + n, std::memory_order_release);
    }
};

// =============================================================================
// 6. DEMO : a tiny scenario you can trace by hand
// =============================================================================

#define CHECK(cond) \
    do { if (!(cond)) { std::printf("CHECK FAILED line %d: %s\n", __LINE__, #cond); std::exit(1); } } while (0)

void demo() {
    std::printf("================ DEMO ================\n\n");
    TurboBook book(1000, 64);
    book.sink.print = true;

    std::printf("Five orders arrive. None of them cross, so they all rest:\n");
    book.limit(1, Side::Sell, 101, 100);
    book.limit(2, Side::Sell, 101,  50);   // same price as #1, arrived later: queues behind #1
    book.limit(3, Side::Sell, 102,  70);
    book.limit(4, Side::Buy,   99,  80);
    book.limit(5, Side::Buy,  100,  40);
    book.print();
    CHECK(book.best_bid() == 100 && book.best_ask() == 101);
    CHECK(book.sink.count == 0);

    std::printf("Order #6: BUY 120 @ 101. It crosses the asks at 101.\n");
    std::printf("#1 was first in line so it fills completely, then #2 gives the last 20:\n");
    book.limit(6, Side::Buy, 101, 120);
    book.print();
    CHECK(book.sink.count == 2 && book.sink.volume == 120);
    CHECK(book.volume_at(101) == 30);       // 30 left of order #2
    CHECK(book.best_ask() == 101);

    std::printf("Cancel order #3 (the 70 @ 102):\n");
    CHECK(book.cancel(3));
    CHECK(!book.cancel(3));                 // cancelling twice fails the second time
    CHECK(!book.cancel(1));                 // #1 was already fully filled
    book.print();

    std::printf("Order #7: SELL 60 at market. It takes the best bid first (100), then 99:\n");
    book.market(7, Side::Sell, 60);
    book.print();
    CHECK(book.sink.count == 4 && book.sink.volume == 180);
    CHECK(book.best_bid() == 99 && book.volume_at(99) == 60);
    CHECK(book.live_orders() == 2);         // what's left of #2 and of #4

    std::printf("All demo checks passed.\n\n");
}

// =============================================================================
// 7. BENCHMARK : same order stream through every book, then through two threads
// =============================================================================
//
// Rules of honest measurement used here:
//   - The whole stream is generated BEFORE the clock starts.
//   - A fixed seed means every run and every engine sees identical input.
//   - Throughput (average) and per-message latency (percentiles) are measured
//     in separate passes, because reading the clock twice per message costs
//     about as much as the work being measured.
//   - Each measurement is repeated and the best run is kept, to filter out
//     noise from other programs on the machine.
//   - Every run must end with exactly the same trades and the same final book.
//     A faster engine that gives different answers is not faster, it is wrong.

enum class MsgType : uint8_t { Limit, Ioc, Cancel };
struct Msg { MsgType type; Side side; OrderId id; Price px; Qty qty; };

constexpr Price NUM_TICKS = 1 << 14;   // 16,384 possible prices

// A synthetic market: a "fair price" that drifts as a random walk, with
//   50% passive limit orders placed a few ticks away from it,
//   42% cancels of earlier orders (in real markets most orders are cancelled),
//    8% aggressive IOC orders that cross the spread and cause trades.
std::vector<Msg> make_flow(size_t n, uint64_t seed) {
    std::mt19937_64 rng(seed);
    auto rnd = [&](uint32_t k) { return uint32_t(rng() % k); };   // roughly uniform in [0, k)

    std::vector<Msg> flow;
    flow.reserve(n);
    std::vector<OrderId> maybe_live;       // ids we could cancel (some will have traded already)
    Price   mid     = NUM_TICKS / 2;
    OrderId next_id = 1;
    size_t  warmup  = std::min<size_t>(n / 10, 50000);   // start by building some depth

    while (flow.size() < n) {
        if (rnd(40) == 0) mid += Price(rnd(3)) - 1;      // fair price drifts by -1, 0 or +1
        mid = std::clamp(mid, Price(200), Price(NUM_TICKS - 200));

        uint32_t r    = flow.size() < warmup ? 0 : rnd(100);
        Side     side = rnd(2) ? Side::Buy : Side::Sell;

        if (r < 50) {                                    // passive: most land close to the mid
            Price off = 1 + Price(std::min(rnd(40), rnd(40)));
            Price px  = side == Side::Buy ? mid - off : mid + off;
            flow.push_back({MsgType::Limit, side, next_id, px, 1 + rnd(100)});
            maybe_live.push_back(next_id++);
        } else if (r < 92 && !maybe_live.empty()) {      // cancel a random earlier order
            size_t k = rng() % maybe_live.size();
            flow.push_back({MsgType::Cancel, Side::Buy, maybe_live[k], 0, 0});
            maybe_live[k] = maybe_live.back();
            maybe_live.pop_back();
        } else {                                         // aggressive: priced through the mid
            Price px = side == Side::Buy ? mid + 3 : mid - 3;
            flow.push_back({MsgType::Ioc, side, next_id++, px, 1 + rnd(150)});
        }
    }
    return flow;
}

template <class Book>
inline void apply(Book& book, const Msg& m) {
    switch (m.type) {
        case MsgType::Limit:  book.limit(m.id, m.side, m.px, m.qty);       break;
        case MsgType::Ioc:    book.limit(m.id, m.side, m.px, m.qty, true); break;
        case MsgType::Cancel: book.cancel(m.id);                           break;
    }
}

using Clock = std::chrono::steady_clock;
inline uint64_t ns_between(Clock::time_point a, Clock::time_point b) {
    return uint64_t(std::chrono::duration_cast<std::chrono::nanoseconds>(b - a).count());
}

// What the book looked like after the whole stream: used to compare engines.
struct Outcome {
    uint64_t trades, volume, checksum;
    Price    bid, ask;
    size_t   live;
    bool operator==(const Outcome& o) const {
        return trades == o.trades && volume == o.volume && checksum == o.checksum &&
               bid == o.bid && ask == o.ask && live == o.live;
    }
};

// `lookahead` > 0 lets the engine see that many messages ahead, as it could if
// they were waiting in a queue. Only TurboBook does anything with it.
template <class Book>
Outcome bench(const char* name, const std::vector<Msg>& flow, size_t lookahead = 0) {
    const size_t n = flow.size();
    Outcome out{};

    // Pass 1: throughput. One clock read before, one after. Best of 3 runs.
    uint64_t best_total = UINT64_MAX;
    for (int run = 0; run < 3; ++run) {
        Book book(NUM_TICKS, n);
        const size_t last = n > lookahead ? n - lookahead : 0;
        auto t0 = Clock::now();
        if (lookahead == 0) {
            for (const Msg& m : flow) apply(book, m);
        } else {
            for (size_t i = 0; i < last; ++i) { book.hint(flow[i + lookahead].id); apply(book, flow[i]); }
            for (size_t i = last; i < n; ++i) apply(book, flow[i]);
        }
        auto t1 = Clock::now();
        best_total = std::min(best_total, ns_between(t0, t1));
        out = {book.sink.count, book.sink.volume, book.sink.checksum,
               book.best_bid(), book.best_ask(), book.live_orders()};
    }
    double mean = double(best_total) / double(n);

    if (lookahead > 0) {
        // Timing each message separately would put two clock reads between
        // messages and give every prefetch far more time than it really gets.
        // The honest percentiles for look-ahead come from the two-thread test.
        std::printf("  %-19s %7.1f %9.2f %7s %7s %7s %10s\n", name, mean, 1000.0 / mean, "-", "-", "-", "-");
        return out;
    }

    // Pass 2: latency of every single message, to see the slow outliers.
    std::vector<uint32_t> lat(n);
    {
        Book book(NUM_TICKS, n);
        for (size_t i = 0; i < n; ++i) {
            auto t0 = Clock::now();
            apply(book, flow[i]);
            auto t1 = Clock::now();
            lat[i] = uint32_t(std::min<uint64_t>(ns_between(t0, t1), UINT32_MAX));
        }
    }
    std::sort(lat.begin(), lat.end());
    auto pct = [&](double p) { return lat[std::min(n - 1, size_t(p * double(n)))]; };

    std::printf("  %-19s %7.1f %9.2f %7u %7u %7u %10u\n",
                name, mean, 1000.0 / mean, pct(0.50), pct(0.99), pct(0.999), lat.back());
    return out;
}

// -----------------------------------------------------------------------------
// The two-thread test: can the engine keep up when messages ARRIVE at a set rate?
// -----------------------------------------------------------------------------
//
// Throughput alone hides waiting. If messages arrive faster than they are
// handled, a queue builds up and every later message waits longer and longer.
// So the gateway thread releases messages on a fixed timetable (message i is
// due at i / rate) and for every message we record
//
//     latency = time the engine finished it  -  time it was DUE to be sent
//
// Measuring from the due time, not from the actual send time, matters: if the
// system stalls, the messages that were held back are charged for the stall
// too. Leaving them out is a classic mistake known as "coordinated omission".
//
// Messages are released in small bursts, like network packets that carry
// several orders each. The engine reads the clock once per batch, so a latency
// can be overstated by up to one batch (about a microsecond), never understated.
// A rate of 0 means "as fast as possible" and measures throughput only.

constexpr size_t QUEUE_CAPACITY = 1 << 16;   // messages the queue can hold
constexpr size_t BURST          = 16;        // messages the gateway releases at once
constexpr size_t BATCH          = 64;        // most messages the engine takes between clock reads
constexpr size_t LOOKAHEAD      = 8;         // how many messages ahead the engine prefetches

struct PipeResult {
    Outcome  out;
    double   achieved;              // million messages per second actually completed
    uint32_t p50, p99, p999, max;   // nanoseconds
};

PipeResult run_pipeline(const std::vector<Msg>& flow, double rate_millions_per_sec) {
    const size_t n          = flow.size();
    const bool   paced      = rate_millions_per_sec > 0;
    const double ns_per_msg = paced ? 1000.0 / rate_millions_per_sec : 0.0;

    TurboBook book(NUM_TICKS, n);
    SpscQueue<Msg> queue(QUEUE_CAPACITY);
    std::vector<uint32_t> lat(paced ? n : 0);

    // Both threads count time from the same starting gun, set slightly in the
    // future so that the gateway thread is already running when it fires.
    const Clock::time_point start = Clock::now() + std::chrono::milliseconds(5);
    auto now_ns = [start]() -> int64_t {
        return std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - start).count();
    };
    // Every message in a burst shares the due time of the burst's first message.
    auto due_ns = [ns_per_msg](size_t i) { return int64_t(double(i / BURST * BURST) * ns_per_msg); };

    // ---- gateway thread: releases messages on schedule ----------------------
    std::thread gateway([&] {
        while (now_ns() < 0) {}
        for (size_t i = 0; i < n; i += BURST) {
            if (paced) while (now_ns() < due_ns(i)) {}             // wait for this burst's due time
            const size_t count = std::min(BURST, n - i);
            while (!queue.push(&flow[i], count)) spin_pause();      // queue full: wait for the engine
        }
    });

    // ---- this thread: the matching engine -----------------------------------
    size_t done = 0;
    while (done < n) {
        const Msg* run = nullptr;
        const size_t ready = queue.peek(run);                       // everything waiting right now
        if (ready == 0) continue;                                   // nothing yet: look again
        const size_t k = std::min(ready, BATCH);                    // handle at most one batch of it
        for (size_t i = 0; i < k; ++i) {
            if (i + LOOKAHEAD < ready) book.hint(run[i + LOOKAHEAD].id);   // may look past this batch
            apply(book, run[i]);
        }
        queue.consume(k);
        if (paced) {
            const int64_t t = now_ns();
            for (size_t i = done; i < done + k; ) {
                // Messages i .. burst_end-1 belong to one burst, so they share one due time.
                const size_t   burst_end = std::min(done + k, (i / BURST + 1) * BURST);
                const uint32_t waited    = uint32_t(std::clamp<int64_t>(t - due_ns(i), 0, UINT32_MAX));
                std::fill(lat.begin() + i, lat.begin() + burst_end, waited);
                i = burst_end;
            }
        }
        done += k;
    }
    const double seconds = double(now_ns()) / 1e9;
    gateway.join();

    PipeResult r{};
    r.out = {book.sink.count, book.sink.volume, book.sink.checksum,
             book.best_bid(), book.best_ask(), book.live_orders()};
    r.achieved = double(n) / seconds / 1e6;
    if (paced) {
        std::sort(lat.begin(), lat.end());
        auto pct = [&](double p) { return lat[std::min(n - 1, size_t(p * double(n)))]; };
        r.p50 = pct(0.50); r.p99 = pct(0.99); r.p999 = pct(0.999); r.max = lat.back();
    }
    return r;
}

int main(int argc, char** argv) {
    size_t n = argc > 1 ? std::strtoull(argv[1], nullptr, 10) : 2000000;

    demo();

    std::vector<Msg> flow = make_flow(n, 42);
    size_t new_orders = 0;
    for (const Msg& m : flow) new_orders += (m.type != MsgType::Cancel);
    const double order_share = double(new_orders) / double(n);

    // ---------------- benchmark 1: each engine alone, one thread ----------------
    std::printf("===== BENCHMARK 1: one thread, engine only =====\n\n");

    // How long does reading the clock itself take? The percentile columns include this.
    uint64_t overhead = 0;
    for (int i = 0; i < 1000000; ++i) {
        auto a = Clock::now();
        auto b = Clock::now();
        overhead += ns_between(a, b);
    }

    std::printf("  %zu messages, times in nanoseconds\n\n", n);
    std::printf("  %-19s %7s %9s %7s %7s %7s %10s\n",
                "engine", "mean", "M msgs/s", "p50", "p99", "p99.9", "max");
    Outcome a = bench<MapBook>("MapBook", flow);
    Outcome b = bench<FastBook>("FastBook", flow);
    Outcome c = bench<TurboBook>("TurboBook", flow);
    Outcome d = bench<TurboBook>("TurboBook+lookahead", flow, LOOKAHEAD);
    bool identical = (a == b) && (b == c) && (c == d);

    std::printf("\n  clock overhead: about %.0f ns, included in p50/p99/p99.9/max but not in mean\n",
                double(overhead) / 1e6);
    std::printf("  trades: %llu   volume traded: %llu   orders still resting: %zu\n",
                (unsigned long long)a.trades, (unsigned long long)a.volume, a.live);
    std::printf("  final best bid / ask: %d / %d\n\n", a.bid, a.ask);

    // ---------------- benchmark 2: gateway thread -> queue -> engine ----------------
    std::printf("===== BENCHMARK 2: two threads, gateway -> SpscQueue -> TurboBook =====\n\n");
    if (std::thread::hardware_concurrency() < 2)
        std::printf("  WARNING: this machine reports fewer than 2 CPUs; these numbers will be meaningless.\n\n");
    std::printf("  latency = engine finished the message - message was due to be sent (nanoseconds)\n\n");
    std::printf("  %14s %14s %9s %9s %9s %11s\n",
                "arrival M/s", "handled M/s", "p50", "p99", "p99.9", "max");

    PipeResult flat_out = run_pipeline(flow, 0.0);
    identical = identical && (flat_out.out == a);
    std::printf("  %14s %14.1f %9s %9s %9s %11s\n", "unlimited", flat_out.achieved, "-", "-", "-", "-");

    for (double rate : {5.0, 10.0, 20.0, 35.0, 50.0}) {
        PipeResult r = run_pipeline(flow, rate);
        identical = identical && (r.out == a);
        std::printf("  %14.1f %14.1f %9u %9u %9u %11u\n", rate, r.achieved, r.p50, r.p99, r.p999, r.max);
    }

    std::printf("\n  %.0f%% of messages are new orders and the rest are cancels, so\n", order_share * 100.0);
    std::printf("  %.1f M messages/s unlimited = %.1f M new orders/s.\n\n",
                flat_out.achieved, flat_out.achieved * order_share);

    if (identical) {
        std::printf("  PASS: every engine and every pipeline run produced identical trades and final books.\n");
        return 0;
    }
    std::printf("  FAIL: results differ between runs. Something has a bug.\n");
    return 1;
}
