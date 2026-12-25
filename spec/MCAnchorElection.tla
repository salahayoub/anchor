------------------------- MODULE MCAnchorElection -------------------------
(* Bounds and fairness for running AnchorElection with TLC. *)

EXTENDS AnchorElection, TLC

CONSTANTS
    MaxTerm,
    MaxLogLen,
    MaxMessages,
    Designated,    \* the node allowed to start the last election
    Alive          \* nodes that are up in TwoOfThreeSpec

SafetyConstraint ==
    /\ \A s \in Server : currentTerm[s] <= MaxTerm /\ Len(log[s]) <= MaxLogLen
    /\ Cardinality(messages) <= MaxMessages

\* Don't use this for liveness, or when some voters are in DynamicPromoted.
VoterSymmetry == Permutations(Voters)

-----------------------------------------------------------------------------
(* Liveness. A state constraint can hide liveness errors, so terms are       *)
(* bounded in the action. Everybody can time out until MaxTerm - 1 and split *)
(* the vote. The last term belongs to Designated, which stands in for the    *)
(* randomized timeouts.                                                      *)

TimeoutBounded(s) ==
    /\ \/ currentTerm[s] < MaxTerm - 1
       \/ s = Designated /\ currentTerm[s] < MaxTerm
    /\ StartElection(s)

ElectionNext(nodes) ==
    \/ \E s \in nodes : TimeoutBounded(s)
    \/ \E s \in nodes, m \in messages :
        \/ HandleVoteRequest(s, m)
        \/ HandleVoteResponse(s, m)

Fairness(nodes) ==
    /\ WF_vars(TimeoutBounded(Designated))
    /\ \A s \in nodes :
        /\ WF_vars(\E m \in messages : HandleVoteRequest(s, m))
        /\ WF_vars(\E m \in messages : HandleVoteResponse(s, m))

EventuallyLeader == <>(\E s \in Voters : state[s] = Leader)

LivenessSpec   == Init /\ [][ElectionNext(Server)]_vars /\ Fairness(Server)
TwoOfThreeSpec == Init /\ [][ElectionNext(Alive)]_vars /\ Fairness(Alive)

\* One entry committed and compacted everywhere in term 1, then the leader died.
InitCompacted ==
    /\ state          = [s \in Server |-> Follower]
    /\ currentTerm    = [s \in Server |-> 1]
    /\ votedFor       = [s \in Server |-> Nil]
    /\ votesReceived  = [s \in Server |-> {}]
    /\ electionTerm   = [s \in Server |-> 0]
    /\ leaderID       = [s \in Server |-> Nil]
    /\ diskTerm       = [s \in Server |-> 1]
    /\ diskVotedFor   = [s \in Server |-> Nil]
    /\ log            = [s \in Server |-> <<[term |-> 1]>>]
    /\ commitIndex    = [s \in Server |-> 1]
    /\ matchIndex     = [s \in Server |-> NoMatch]
    /\ compactedIndex = [s \in Server |-> 1]
    /\ messages       = {}
    /\ elections      = {}
    /\ votesGranted   = {}
    /\ committed      = {[index |-> 1, term |-> 1, commitTerm |-> 1]}

CompactedSpec == InitCompacted /\ [][ElectionNext(Server)]_vars /\ Fairness(Server)

=============================================================================
