# TLA+ spec of the leader election

`AnchorElection.tla` describes how anchor elects a leader. It follows the Go code, not the Raft paper, so it also contains the mistakes the code makes. Each mistake has a switch: with all of them off the election is correct within the bounds I checked, and turning one on gives a counterexample.

`MCAnchorElection.tla` adds the bounds and fairness that TLC needs.

## Running it

You need Java and [tla2tools.jar](https://github.com/tlaplus/tlaplus/releases) in this folder.

```powershell
.\run_tlc.ps1          # everything, a few minutes
.\run_tlc.ps1 bug_*    # only the bugs
```

To see a counterexample, run one config directly:

```
java -cp tla2tools.jar tlc2.TLC -deadlock -config bug_step_down.cfg MCAnchorElection.tla
```

## What holds

| Config | Checks | Distinct states |
| --- | --- | ---: |
| `safety_election` | 3 nodes, 3 terms, heartbeats and restarts | 41,885 |
| `safety_log` | 3 nodes, 2 terms, 2 log entries, commits and restarts | 61,190 |
| `live` | a leader is eventually elected, also after a split vote | 41,913 |
| `live_compacted` | same, after the log was compacted | 9 |
| `live_two_of_three` | same, with one node down | 82 |
| `sim_5nodes` | 5 nodes, 4 terms, 3 log entries, random runs | |

The two safety configs also limit the number of messages (10 and 8). `sim_5nodes` is random simulation, so it doesn't cover everything.

## Bugs found

None of these are fixed in the Go code yet.

**`bug_step_down`**: `stepDownToFollower` saves the new term, then clears `votedFor`, then sets the state. If the second write fails it returns early and a leader stays leader in a term it never won. Two leaders in one term.

**`bug_start_election`**: `startElection` increments the term in memory before saving it. If the write fails and the node restarts, it forgets the term and can vote twice in it.

**`bug_stale_election_term`**: same function, no restart needed. After a failed write `electionTerm` and `votesReceived` are still those of the previous election, and `handleVoteResponse` compares the response with `electionTerm`. A late vote from the old term can make the node leader in the new one.

**`bug_vote_revert`**: when saving a vote fails, `handleVoteRequest` sets `votedFor` to `""` instead of its previous value. If the request was a duplicate, the first vote is forgotten and the node can vote for somebody else.

**`bug_nonvoter`**: the election timer in `run` only checks that the node isn't the leader. A non-voter can start an election and win it.

**`bug_compaction`**: once the whole log is compacted, `LastIndex` returns the compacted index and `GetLog` refuses to read it, so `getLastLogInfo` fails. Nobody asks for votes and nobody grants them. It should fall back to the index and term of the snapshot.

**`bug_promoted_voter`**: votes are stored by peer address but `isVoterUnlocked` compares IDs. If a node joined with an ID different from its address, its vote is never counted, but it still raises the quorum.

## What the model leaves out

Two problems are in the Go code but not in the model, so the results above say nothing about them:

- `replayLogEntries` treats every entry on disk as committed after a restart. The model keeps the old `commitIndex`.
- `handleAppendEntries` can move `commitIndex` backwards on an old message. The model takes the maximum.

Membership changes, installing snapshots and the read-only queries are not modelled either. Timeouts have no duration, a node can time out whenever it wants.
