#pragma once

#include "kafka/service.h"
#include "matching/matching_engine.h"
#include "service/exchange_core.h"

// the engine thread: the only thread that touches the order books.
// it pops a request, matches it, pushes the resulting trades. no I/O, no locks,
// no allocation and no logging happen on this thread.

namespace exchange::kafka {

    // a few hundred thousand resting orders per book; ~45 MB per symbol
    using Engine = matching::MatchingEngine<131'072, 16'384, 8'192, 16'384>;
    using Core = service::ExchangeCore<Engine>;

    void run_engine(Core& core, InboundQueue& inbound, OutboundQueue& outbound, Stats& stats, RunState& state);
}
