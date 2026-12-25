--------------------------- MODULE AnchorElection ---------------------------
(* Leader election in anchor, with enough of the log to state leader        *)
(* completeness. Follows the Go code (pkg/raft, pkg/storage) rather than    *)
(* the paper, including the places where the two disagree. The switches     *)
(* below turn those places on one at a time.                                *)

EXTENDS Naturals, FiniteSets, Sequences

CONSTANTS
    Server,
    Voters,
    DynamicPromoted,        \* voters that joined later, with ID different from address
    Nil,

    AllowReplication,
    AllowCrash,
    AllowNonVoterElection,  \* run() never checks that the node is a voter

    \* disk write errors
    FaultStepDown,          \* second write in stepDownToFollower
    FaultStartElection,     \* either write in startElection
    FaultVoteRevert,        \* the write in handleVoteRequest

    CompactionBug           \* last log entry can't be read once it is compacted

ASSUME /\ Voters \subseteq Server
       /\ DynamicPromoted \subseteq Voters
       /\ Nil \notin Server
       /\ {AllowReplication, AllowCrash, AllowNonVoterElection, FaultStepDown,
           FaultStartElection, FaultVoteRevert, CompactionBug} \subseteq BOOLEAN

VARIABLES
    \* in memory, same names as the fields of the Raft struct
    state, currentTerm, votedFor, votesReceived, electionTerm, leaderID,

    \* in BoltDB
    diskTerm, diskVotedFor,

    \* The log is never shortened by compaction, only compactedIndex moves.
    log, commitIndex, matchIndex, compactedIndex,

    \* Set of every message sent so far. Nothing is removed, so a message can
    \* arrive late, twice or never.
    messages,

    \* history, only used by the invariants
    elections, votesGranted, committed

nodeVars == <<state, currentTerm, votedFor, votesReceived, electionTerm, leaderID>>
diskVars == <<diskTerm, diskVotedFor>>
logVars  == <<log, commitIndex, matchIndex, compactedIndex>>
history  == <<elections, votesGranted, committed>>
vars     == <<nodeVars, diskVars, logVars, messages, history>>

Follower  == "Follower"
Candidate == "Candidate"
Leader    == "Leader"

-----------------------------------------------------------------------------

Min(a, b) == IF a <= b THEN a ELSE b
Max(a, b) == IF a >= b THEN a ELSE b

Quorum == (Cardinality(Voters) \div 2) + 1

\* Peer votes are stored by address but isVoterUnlocked looks them up by ID,
\* so a vote from a DynamicPromoted peer is lost. A node's own vote is stored
\* by ID and always counts.
CountVotes(s, votes) ==
    Cardinality({v \in votes \cap Voters : v = s \/ v \notin DynamicPromoted})

LastIndex(s) == Len(log[s])
LastTerm(s)  == IF log[s] = <<>> THEN 0 ELSE log[s][Len(log[s])].term

\* getLastLogInfo: LastIndex() returns compactedIndex, then GetLog() on that
\* same index returns ErrCompacted.
LastLogUnreadable(s) ==
    /\ CompactionBug
    /\ compactedIndex[s] > 0
    /\ Len(log[s]) <= compactedIndex[s]

UpToDate(m, s) ==
    \/ m.lastLogTerm > LastTerm(s)
    \/ m.lastLogTerm = LastTerm(s) /\ m.lastLogIndex >= LastIndex(s)

Send(m) == messages' = messages \cup {m}

VoteReply(s, to, term, granted) ==
    [type |-> "VoteResponse", term |-> term, from |-> s, to |-> to,
     voteGranted |-> granted]

AppendReply(s, to, term, ok, match) ==
    [type |-> "AppendEntriesResponse", term |-> term, from |-> s, to |-> to,
     success |-> ok, matchIdx |-> match]

CommitRecords(l, upTo, term) ==
    {[index |-> i, term |-> l[i].term, commitTerm |-> term] : i \in 1..upTo}

NoMatch == [t \in Server |-> 0]

-----------------------------------------------------------------------------

Init ==
    /\ state          = [s \in Server |-> Follower]
    /\ currentTerm    = [s \in Server |-> 0]
    /\ votedFor       = [s \in Server |-> Nil]
    /\ votesReceived  = [s \in Server |-> {}]
    /\ electionTerm   = [s \in Server |-> 0]
    /\ leaderID       = [s \in Server |-> Nil]
    /\ diskTerm       = [s \in Server |-> 0]
    /\ diskVotedFor   = [s \in Server |-> Nil]
    /\ log            = [s \in Server |-> <<>>]
    /\ commitIndex    = [s \in Server |-> 0]
    /\ matchIndex     = [s \in Server |-> NoMatch]
    /\ compactedIndex = [s \in Server |-> 0]
    /\ messages       = {}
    /\ elections      = {}
    /\ votesGranted   = {}
    /\ committed      = {}

-----------------------------------------------------------------------------
(* stepDownToFollower *)

\* Used when a response carries a higher term.
StepDown(s, term) ==
    /\ term > currentTerm[s]
    /\ state'        = [state EXCEPT ![s] = Follower]
    /\ currentTerm'  = [currentTerm EXCEPT ![s] = term]
    /\ diskTerm'     = [diskTerm EXCEPT ![s] = term]
    /\ votedFor'     = [votedFor EXCEPT ![s] = Nil]
    /\ diskVotedFor' = [diskVotedFor EXCEPT ![s] = Nil]
    /\ matchIndex'   = [matchIndex EXCEPT ![s] = NoMatch]
    /\ UNCHANGED <<votesReceived, electionTerm, leaderID, log, commitIndex,
                   compactedIndex, messages, history>>

\* The term is written, clearing votedFor fails, and the function returns
\* before it sets the state. A leader stays leader in the new term.
StepDownFails(s, term) ==
    /\ FaultStepDown
    /\ term > currentTerm[s]
    /\ diskTerm'    = [diskTerm EXCEPT ![s] = term]
    /\ currentTerm' = [currentTerm EXCEPT ![s] = term]
    /\ votedFor'    = [votedFor EXCEPT ![s] = Nil]
    /\ UNCHANGED <<state, votesReceived, electionTerm, leaderID,
                   diskVotedFor, logVars, messages, history>>

-----------------------------------------------------------------------------
(* startElection *)

CanStart(s) ==
    /\ state[s] # Leader
    /\ AllowNonVoterElection \/ s \in Voters

StartElection(s) ==
    /\ CanStart(s)
    /\ LET term  == currentTerm[s] + 1
           \* The log is read after the term and the vote are saved, so on an
           \* error the node is a candidate that never asked for votes.
           stuck == LastLogUnreadable(s)
           \* single-node cluster
           won   == ~stuck /\ CountVotes(s, {s}) >= Quorum
           reqs  == {[type         |-> "VoteRequest",
                      term         |-> term,
                      from         |-> s,
                      to           |-> t,
                      lastLogIndex |-> LastIndex(s),
                      lastLogTerm  |-> LastTerm(s)] : t \in Server \ {s}}
       IN
       /\ state'         = [state EXCEPT ![s] = IF won THEN Leader ELSE Candidate]
       /\ currentTerm'   = [currentTerm EXCEPT ![s] = term]
       /\ diskTerm'      = [diskTerm EXCEPT ![s] = term]
       /\ votedFor'      = [votedFor EXCEPT ![s] = s]
       /\ diskVotedFor'  = [diskVotedFor EXCEPT ![s] = s]
       /\ votesReceived' = [votesReceived EXCEPT ![s] = {s}]
       /\ electionTerm'  = [electionTerm EXCEPT ![s] = term]
       /\ leaderID'      = [leaderID EXCEPT ![s] = IF won THEN s ELSE @]
       /\ matchIndex'    = [matchIndex EXCEPT ![s] = IF won THEN NoMatch ELSE @]
       /\ messages'      = IF stuck THEN messages ELSE messages \cup reqs
       /\ votesGranted'  = votesGranted \cup
                           {[term |-> term, voter |-> s, candidate |-> s]}
       /\ elections'     = IF won
                           THEN elections \cup {[term |-> term, leader |-> s]}
                           ELSE elections
       /\ UNCHANGED <<log, commitIndex, compactedIndex, committed>>

\* Writing the term fails. It was already incremented in memory.
StartElectionTermFails(s) ==
    /\ FaultStartElection
    /\ CanStart(s)
    /\ state'       = [state EXCEPT ![s] = Candidate]
    /\ currentTerm' = [currentTerm EXCEPT ![s] = @ + 1]
    /\ UNCHANGED <<votedFor, votesReceived, electionTerm, leaderID,
                   diskVars, logVars, messages, history>>

\* Writing the vote fails. votesReceived and electionTerm still belong to the
\* previous election.
StartElectionVoteFails(s) ==
    /\ FaultStartElection
    /\ CanStart(s)
    /\ state'       = [state EXCEPT ![s] = Candidate]
    /\ currentTerm' = [currentTerm EXCEPT ![s] = @ + 1]
    /\ diskTerm'    = [diskTerm EXCEPT ![s] = currentTerm[s] + 1]
    /\ votedFor'    = [votedFor EXCEPT ![s] = s]
    /\ UNCHANGED <<votesReceived, electionTerm, leaderID,
                   diskVotedFor, logVars, messages, history>>

-----------------------------------------------------------------------------
(* handleRPC + handleVoteRequest *)

ProcessVoteRequest(s, m) ==
    LET newer    == m.term > currentTerm[s]
        voted    == IF newer THEN Nil ELSE votedFor[s]
        diskVote == IF newer THEN Nil ELSE diskVotedFor[s]
        grant    == /\ voted \in {Nil, m.from}
                    /\ ~LastLogUnreadable(s)
                    /\ UpToDate(m, s)
    IN
    /\ m.term >= currentTerm[s]
    /\ state'       = [state EXCEPT ![s] = IF newer THEN Follower ELSE @]
    /\ currentTerm' = [currentTerm EXCEPT ![s] = m.term]
    /\ diskTerm'    = [diskTerm EXCEPT ![s] = IF newer THEN m.term ELSE @]
    /\ matchIndex'  = [matchIndex EXCEPT ![s] = IF newer THEN NoMatch ELSE @]
    /\ \/ /\ votedFor'     = [votedFor EXCEPT ![s] = IF grant THEN m.from ELSE voted]
          /\ diskVotedFor' = [diskVotedFor EXCEPT ![s] = IF grant THEN m.from ELSE diskVote]
          /\ Send(VoteReply(s, m.from, m.term, grant))
          /\ votesGranted' = IF grant
                             THEN votesGranted \cup
                                  {[term |-> m.term, voter |-> s, candidate |-> m.from]}
                             ELSE votesGranted

       \* The write fails and votedFor is reset to "", even if this node had
       \* already voted for the same candidate.
       \/ /\ FaultVoteRevert
          /\ grant
          /\ votedFor'     = [votedFor EXCEPT ![s] = Nil]
          /\ diskVotedFor' = [diskVotedFor EXCEPT ![s] = diskVote]
          /\ Send(VoteReply(s, m.from, m.term, FALSE))
          /\ UNCHANGED votesGranted
    /\ UNCHANGED <<votesReceived, electionTerm, leaderID, log, commitIndex,
                   compactedIndex, elections, committed>>

HandleVoteRequest(s, m) ==
    /\ m.type = "VoteRequest"
    /\ m.to = s
    /\ \/ /\ m.term < currentTerm[s]
          /\ Send(VoteReply(s, m.from, currentTerm[s], FALSE))
          /\ UNCHANGED <<nodeVars, diskVars, logVars, history>>
       \/ StepDownFails(s, m.term)
       \/ ProcessVoteRequest(s, m)

-----------------------------------------------------------------------------
(* handleVoteResponse *)

CountVote(s, m) ==
    LET votes == votesReceived[s] \cup {m.from}
        won   == CountVotes(s, votes) >= Quorum
    IN
    /\ m.term <= currentTerm[s]
    /\ m.term = electionTerm[s]    \* the code does not compare with currentTerm
    /\ m.voteGranted
    /\ votesReceived' = [votesReceived EXCEPT ![s] = votes]
    /\ state'         = [state EXCEPT ![s] = IF won THEN Leader ELSE @]
    /\ leaderID'      = [leaderID EXCEPT ![s] = IF won THEN s ELSE @]
    /\ matchIndex'    = [matchIndex EXCEPT ![s] = IF won THEN NoMatch ELSE @]
    /\ elections'     = IF won
                        THEN elections \cup {[term |-> currentTerm[s], leader |-> s]}
                        ELSE elections
    /\ UNCHANGED <<currentTerm, votedFor, electionTerm, diskVars, log,
                   commitIndex, compactedIndex, messages, votesGranted, committed>>

HandleVoteResponse(s, m) ==
    /\ m.type = "VoteResponse"
    /\ m.to = s
    /\ state[s] = Candidate
    /\ \/ StepDown(s, m.term)
       \/ StepDownFails(s, m.term)
       \/ CountVote(s, m)

-----------------------------------------------------------------------------
(* Apply *)

ClientRequest(s) ==
    /\ AllowReplication
    /\ state[s] = Leader
    /\ LET newLog == Append(log[s], [term |-> currentTerm[s]])
           alone  == s \in Voters /\ Quorum = 1
       IN
       /\ log'         = [log EXCEPT ![s] = newLog]
       /\ commitIndex' = [commitIndex EXCEPT ![s] = IF alone THEN Len(newLog) ELSE @]
       /\ committed'   = IF alone
                         THEN committed \cup CommitRecords(newLog, Len(newLog), currentTerm[s])
                         ELSE committed
       /\ UNCHANGED <<nodeVars, diskVars, matchIndex, compactedIndex,
                      messages, elections, votesGranted>>

-----------------------------------------------------------------------------
(* sendAppendEntries *)

\* There is no nextIndex: the leader may pick any position in its log and
\* sends at most one entry from there.
SendAppendEntries(s, t) ==
    /\ state[s] = Leader
    /\ t # s
    /\ \E prev \in (IF AllowReplication THEN 0..Len(log[s]) ELSE {0}) :
           Send([type         |-> "AppendEntriesRequest",
                 term         |-> currentTerm[s],
                 from         |-> s,
                 to           |-> t,
                 prevLogIndex |-> prev,
                 prevLogTerm  |-> IF prev = 0 THEN 0 ELSE log[s][prev].term,
                 entries      |-> SubSeq(log[s], prev + 1, Min(prev + 1, Len(log[s]))),
                 leaderCommit |-> commitIndex[s]])
    /\ UNCHANGED <<nodeVars, diskVars, logVars, history>>

-----------------------------------------------------------------------------
(* handleRPC + handleAppendEntries *)

ProcessAppendEntries(s, m) ==
    LET newer   == m.term > currentTerm[s]
        reset   == newer \/ state[s] = Candidate
        prevOk  == \/ m.prevLogIndex = 0
                   \/ /\ m.prevLogIndex <= Len(log[s])
                      /\ log[s][m.prevLogIndex].term = m.prevLogTerm
        idx     == m.prevLogIndex + 1
        keep    == \/ m.entries = <<>>
                   \/ idx <= compactedIndex[s]
                   \/ idx <= Len(log[s]) /\ log[s][idx].term = m.entries[1].term
        lastNew == m.prevLogIndex + Len(m.entries)
    IN
    /\ m.term >= currentTerm[s]
    /\ state'        = [state EXCEPT ![s] = IF reset THEN Follower ELSE @]
    /\ currentTerm'  = [currentTerm EXCEPT ![s] = m.term]
    /\ diskTerm'     = [diskTerm EXCEPT ![s] = IF newer THEN m.term ELSE @]
    /\ votedFor'     = [votedFor EXCEPT ![s] = IF newer THEN Nil ELSE @]
    /\ diskVotedFor' = [diskVotedFor EXCEPT ![s] = IF newer THEN Nil ELSE @]
    /\ leaderID'     = [leaderID EXCEPT ![s] = m.from]
    /\ matchIndex'   = [matchIndex EXCEPT ![s] = IF reset THEN NoMatch ELSE @]
    /\ IF prevOk
       THEN /\ log' = [log EXCEPT ![s] =
                          IF keep THEN @ ELSE SubSeq(@, 1, idx - 1) \o m.entries]
            \* The Go code has no Max here, see the README.
            /\ commitIndex' = [commitIndex EXCEPT ![s] =
                                  Max(@, Min(m.leaderCommit, lastNew))]
            /\ Send(AppendReply(s, m.from, m.term, TRUE, lastNew))
       ELSE /\ Send(AppendReply(s, m.from, m.term, FALSE, 0))
            /\ UNCHANGED <<log, commitIndex>>
    /\ UNCHANGED <<votesReceived, electionTerm, compactedIndex, history>>

HandleAppendEntriesRequest(s, m) ==
    /\ m.type = "AppendEntriesRequest"
    /\ m.to = s
    /\ \/ /\ m.term < currentTerm[s]
          /\ Send(AppendReply(s, m.from, currentTerm[s], FALSE, 0))
          /\ UNCHANGED <<nodeVars, diskVars, logVars, history>>
       \/ StepDownFails(s, m.term)
       \/ ProcessAppendEntries(s, m)

-----------------------------------------------------------------------------
(* handleAppendEntriesResponse + advanceCommitIndex *)

AdvanceCommit(s, m) ==
    LET match   == [matchIndex[s] EXCEPT ![m.from] = Max(@, m.matchIdx)]
        Has(v, i) == IF v = s THEN Len(log[s]) >= i
                     ELSE v \notin DynamicPromoted /\ match[v] >= i
        \* only entries of the current term, figure 8 in the paper
        ready   == {i \in (commitIndex[s] + 1)..Len(log[s]) :
                       /\ log[s][i].term = currentTerm[s]
                       /\ Cardinality({v \in Voters : Has(v, i)}) >= Quorum}
        commit  == IF ready = {} THEN commitIndex[s]
                   ELSE CHOOSE i \in ready : \A j \in ready : i >= j
    IN
    /\ AllowReplication
    /\ m.term = currentTerm[s]
    /\ m.success
    /\ matchIndex'  = [matchIndex EXCEPT ![s] = match]
    /\ commitIndex' = [commitIndex EXCEPT ![s] = commit]
    /\ committed'   = IF ready = {} THEN committed
                      ELSE committed \cup CommitRecords(log[s], commit, currentTerm[s])
    /\ UNCHANGED <<nodeVars, diskVars, log, compactedIndex, messages,
                   elections, votesGranted>>

HandleAppendEntriesResponse(s, m) ==
    /\ m.type = "AppendEntriesResponse"
    /\ m.to = s
    /\ state[s] = Leader
    /\ \/ StepDown(s, m.term)
       \/ StepDownFails(s, m.term)
       \/ AdvanceCommit(s, m)

-----------------------------------------------------------------------------

CompactLog(s) ==
    /\ AllowReplication
    /\ CompactionBug
    /\ commitIndex[s] > compactedIndex[s]
    /\ compactedIndex' = [compactedIndex EXCEPT ![s] = commitIndex[s]]
    /\ UNCHANGED <<nodeVars, diskVars, log, commitIndex, matchIndex,
                   messages, history>>

\* Crash and restart in one step: memory is rebuilt from disk.
Restart(s) ==
    /\ AllowCrash
    /\ state'         = [state EXCEPT ![s] = Follower]
    /\ currentTerm'   = [currentTerm EXCEPT ![s] = diskTerm[s]]
    /\ votedFor'      = [votedFor EXCEPT ![s] = diskVotedFor[s]]
    /\ votesReceived' = [votesReceived EXCEPT ![s] = {}]
    /\ electionTerm'  = [electionTerm EXCEPT ![s] = 0]
    /\ leaderID'      = [leaderID EXCEPT ![s] = Nil]
    /\ matchIndex'    = [matchIndex EXCEPT ![s] = NoMatch]
    /\ UNCHANGED <<diskVars, log, commitIndex, compactedIndex, messages, history>>

Next ==
    \/ \E s \in Server :
        \/ StartElection(s)
        \/ StartElectionTermFails(s)
        \/ StartElectionVoteFails(s)
        \/ ClientRequest(s)
        \/ CompactLog(s)
        \/ Restart(s)
    \/ \E s, t \in Server : SendAppendEntries(s, t)
    \/ \E s \in Server, m \in messages :
        \/ HandleVoteRequest(s, m)
        \/ HandleVoteResponse(s, m)
        \/ HandleAppendEntriesRequest(s, m)
        \/ HandleAppendEntriesResponse(s, m)

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------

TypeOK ==
    /\ state          \in [Server -> {Follower, Candidate, Leader}]
    /\ currentTerm    \in [Server -> Nat]
    /\ votedFor       \in [Server -> Server \cup {Nil}]
    /\ votesReceived  \in [Server -> SUBSET Server]
    /\ electionTerm   \in [Server -> Nat]
    /\ leaderID       \in [Server -> Server \cup {Nil}]
    /\ diskTerm       \in [Server -> Nat]
    /\ diskVotedFor   \in [Server -> Server \cup {Nil}]
    /\ commitIndex    \in [Server -> Nat]
    /\ matchIndex     \in [Server -> [Server -> Nat]]
    /\ compactedIndex \in [Server -> Nat]
    /\ \A s \in Server :
        /\ \A i \in DOMAIN log[s] : log[s][i].term \in Nat
        /\ compactedIndex[s] <= Len(log[s])

\* The second set catches a leader that moved to a new term without winning it.
Leaders ==
    elections \cup
    {[term |-> currentTerm[s], leader |-> s] : s \in {x \in Server : state[x] = Leader}}

ElectionSafety ==
    \A a, b \in Leaders : a.term = b.term => a.leader = b.leader

VoteUniqueness ==
    \A a, b \in votesGranted :
        a.term = b.term /\ a.voter = b.voter => a.candidate = b.candidate

LeaderCompleteness ==
    \A s \in Server : state[s] = Leader =>
        \A c \in committed : c.commitTerm <= currentTerm[s] =>
            /\ c.index <= Len(log[s])
            /\ log[s][c.index].term = c.term

LogMatching ==
    \A s, t \in Server :
        \A i \in 1..Min(Len(log[s]), Len(log[t])) :
            log[s][i].term = log[t][i].term =>
                \A j \in 1..i : log[s][j].term = log[t][j].term

LeaderIsVoter ==
    \A s \in Server : state[s] = Leader => s \in Voters

CandidateConsistent ==
    \A s \in Server : state[s] = Candidate =>
        votedFor[s] = s /\ electionTerm[s] = currentTerm[s]

DiskMemoryConsistent ==
    \A s \in Server :
        currentTerm[s] = diskTerm[s] /\ votedFor[s] = diskVotedFor[s]

TermMonotonicity ==
    [][\A s \in Server :
        /\ currentTerm'[s] >= currentTerm[s]
        /\ diskTerm'[s] >= diskTerm[s]]_vars

=============================================================================
