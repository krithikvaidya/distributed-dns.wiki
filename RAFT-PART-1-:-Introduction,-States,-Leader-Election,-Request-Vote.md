![](file:///C:/Users/Adithya%20Rajesh/Pictures/raft_states.JPG)**RAFT CONSENSUS ALGORITHM**

Raft is a consensus algorithm used in distributed systems to get multiple replicas to agree on some value and hence maintain the same state. As proven by CAP Theorem it is impossible for a distributed system to provide more than 2 of these guarantees : Consistency, Availability and Partition Tolerance. Raft helps to achieve strong consistency and it can function as long as the majority of the nodes are live (i.e. it can support failure of a minority of nodes). However a distributed system using raft compromises on availability because raft will increase latency of operations as it has to coordinate with other nodes and also some other reasons which will be described later.

How raft works is by electing a node from the cluster as the leader which is then put in charge of all client requests. This serves as another reason for the compromise on availability since all read/write requests go to the leader which will create a performance bottleneck if there are a large number of requests coming at the same time.

Raft basically breaks down the consensus problem into 3 subproblems:
Leader Election: A new leader needs to be elected in case of the failure of an existing one.
Log replication: The leader needs to keep the logs of all servers in sync with its own through replication.
Safety: If one of the servers has committed a log entry at a particular index, no other server can apply a different log entry for that index. 

**States in Raft:**
Each node in the cluster exists in one of the following states : Leader, Candidate, Follower (or Dead). There are 5 possible state transistions.
1) Follower to Candidate : When Election timer runs out and follower starts election
2) Candidate to Leader : When Candidate gets majority votes
3) Candidate to Follower : When Candidate gets discover current leader or a higher term
4) Candidate to Candidate : When timer runs out and candidate has no result in election neither majority to become leader nor received response from a higher term or current leader.
5) Leader to Follower : When Leader discover another leader with higher (more latest) term

As stated above all nodes elect one leader during an election. Note that only 1 node can become the leader since it requires a majority of the votes. The rest of the nodes are followers. Raft measures time using intervals called terms. Each term begins with an election and will exist till the next election. 

The leader sends heartbeats at regular intervals to all it's followers to indicate that it is alive and still the leader. When a follower receives a heartbeat it resets its election timer. Suppose in case of node failure or network partition the leader is unable to send heartbeats to some followers then the election timers of those followers will time out and they will change to candidate state and start an election to become the leader by requesting votes from the other nodes. 

Suppose one of the candidates is able to get a majority of the votes then it has won the election and changes to leader state. However amidst the election if a candidate node finds that there is another node with a larger term then it will change its state back to follower and grant this node it's vote. However there is a possibility that the votes are split and no candidate gets a majority. To solve such scenarios raft uses randomized timeouts for election timers (150-300 ms) so that in most cases only 1 node will time out and win the election or in case votes are split then the next election timeout triggered will have enough time difference to elect a leader. 

When the leader has failed and comes back then when it discovers a higher term than its own it will convert to follower similar to how candidates discover another node has been elected leader.

<b>Code Implementation Explained: <b>

Calling the <b>ToFollower()</b> function sets the node's state to follower and other necessary details as seen. If it was previously in leader state then an election timer is started else if it was previously in candidate state the election timer is reset.
```
func (node *RaftNode) ToFollower(term int32) {
	log.Printf("\nIn ToFollower, previous state: %v\n", node.state)
	prevState := node.state
	node.state = Follower
	node.currentTerm = term
	node.votedFor = -1
	node.persistToStorage()

	// CHECK: If node was a leader, start election timer. Else if it was a follower or
	// candidate, reset the election timer.

	if prevState == Leader {
		go node.RunElectionTimer()
	} else {
		go func() {
			node.electionResetEvent <- true
		}()
	}
	log.Printf("\nFinished ToFollower\n")
}
```
<br>
When <b>ToCandidate()</b> function is called it increases the term of the current node and votes for itself and starts an election to become the leader. 

```
func (node *RaftNode) ToCandidate() {

	node.state = Candidate
	node.currentTerm++
	node.votedFor = node.node_meta.replica_id
	node.persistToStorage()
	//we can start an election for the candidate to become the leader
	node.StartElection()
}
```

<br>
When <b>ToLeader()</b> function is called it stops the election timer. It initially sends a "NO-OP" entry to synchronize with the other nodes. When "NO-OP" is added to the follower's logs it commits all the entries to that point (some entries made my previous leader might not have been committed). Also we don't need to worry about logs getting mismatched since we know the node elected as leader has an up-to date log. Then it starts the goroutine to periodically send heartbeats.

```
func (node *RaftNode) ToLeader() {

	log.Printf("\nTransitioned to leader\n")
	// stop election timer since leader doesn't need it
	node.stopElectiontimer <- true

	node.state = Leader

	node.nextIndex = make([]int32, node.node_meta.n_replicas, node.node_meta.n_replicas)
	node.matchIndex = make([]int32, node.node_meta.n_replicas, node.node_meta.n_replicas)

	// initialize nextIndex, matchIndex
	for replica_id := int32(0); replica_id < node.node_meta.n_replicas; replica_id++ {

		if int32(replica_id) == node.node_meta.replica_id {
			continue
		}

		node.nextIndex[replica_id] = int32(len(node.log))
		node.matchIndex[replica_id] = int32(0)

	}

	// send no-op for synchronization
	// first obtain prevLogIndex and prevLogTerm

	var operation []string
	operation = append(operation, "NO-OP")

	node.log = append(node.log, protos.LogEntry{Term: node.currentTerm, Operation: operation, Clientid: " "})

	msg := &protos.AppendEntriesMessage{

		Term:         node.currentTerm,
		LeaderId:     node.node_meta.replica_id,
		LeaderCommit: node.commitIndex,
		LeaderAddr:   node.node_meta.nodeAddress,
		LatestClient: node.node_meta.latestClient,
	}

	node.persistToStorage()
	node.raft_node_mutex.Unlock()

	success := make(chan bool)
	node.LeaderSendAEs("NO-OP", msg, int32(len(node.log)-1), success)
	<-success

	node.raft_node_mutex.Lock()
	node.commitIndex++
	node.persistToStorage()
	node.raft_node_mutex.Unlock()
	node.commits_ready <- 1

	go node.HeartBeats()
}
```
<br>
<b>RunElectionTimer()</b> function starts randomized timeouts in the range of 150-300ms as suggested in the paper and if a node doesn't get a heartbeat/msg from a leader in that timer period it will call ToCandidate(). Whenever it gets a msg/heartbeat the node resets the election timer. When it receives on the stop election timer channel it quits the function.

```
func (node *RaftNode) RunElectionTimer() {

	// 150 - 300 ms random timeout was mentioned in the paper
	duration := time.Duration(150+rand.Intn(150)) * time.Millisecond

	select {

	case <-time.After(duration): // for timeout to call election

		node.raft_node_mutex.Lock()

		// by the time the lock was acquired, if the electionResetEvent or the stopElectionTimer channels
		// are written to, don't transition to candidate.
		select {

		case <-node.stopElectiontimer: //to stop timer
			node.raft_node_mutex.Unlock()
			return

		case <-node.electionResetEvent: //to reset timer when heartbeat/msg received

			node.raft_node_mutex.Unlock()
			go node.RunElectionTimer()
			return

		default:
			break // break out of select block
		}

		log.Printf("\nElection timer runs out.\n")

		// if node was a follower, transition to candidate and start election
		// if node was already candidate, restart election

		node.ToCandidate()

		node.raft_node_mutex.Unlock()
		return
	case <-node.stopElectiontimer: //to stop timer
		return
	case <-node.electionResetEvent: //to reset timer when heartbeat/msg received
		go node.RunElectionTimer()
		return
	}
}
```
<br>
<b>StartElection()</b> is called by a node in candidate state. The node calling votes for itself and then sends request vote RPC's to the rest of the nodes. If it gets a majority of the votes it implies the node has been chosen as the leader and it will call the ToLeader() function. Each vote request is sent concurrently as a goroutine so that it is non-blocking. Suppose the term received from a node is greater than the it's term then the candidate node will call ToFollower() and set it's term to that received term. In the case the election ends in split votes scenario the timer will timeout and the candidate can again start election after a randomized timeout.

```
func (node *RaftNode) StartElection() {

	var received_votes int32 = 1
	replica_id := int32(0)

	for _, client_obj := range node.node_meta.peer_replica_clients {

		if replica_id == node.node_meta.replica_id {
			replica_id++
			continue
		}

		go func(node *RaftNode, client_obj protos.ConsensusServiceClient, replica_id int32) {

			node.raft_node_mutex.RLock()
			// log.Printf("\nRLock in StartElection\n")

			latestLogIndex := int32(-1)
			latestLogTerm := int32(-1)

			if logLen := int32(len(node.log)); logLen > 0 {
				latestLogIndex = logLen - 1
				latestLogTerm = node.log[latestLogIndex].Term
			}

			args := protos.RequestVoteMessage{
				Term:         node.currentTerm,
				CandidateId:  node.node_meta.replica_id,
				LastLogIndex: latestLogIndex,
				LastLogTerm:  latestLogTerm,
			}

			node.raft_node_mutex.RUnlock()
			// log.Printf("\nRUnLock in StartElection\n")

			//request vote and get reply
			response, err := client_obj.RequestVote(context.Background(), &args)

			node.raft_node_mutex.Lock()
			// log.Printf("\nLock in StartElection after response\n")
			if err == nil {

				// log.Printf("\nReceived reply from %v\n", replica_id)

				// by the time the RPC call returns an answer, this replica might have already transitioned to another state.

				if node.state != Candidate {
					node.raft_node_mutex.Unlock()
					return
				}

				if response.Term > node.currentTerm { // the response node has higher term than current one

					node.ToFollower(response.Term)
					node.raft_node_mutex.Unlock()
					return

				} else if response.Term == node.currentTerm {

					if response.VoteGranted {

						// log.Printf("\nReceived vote from %v\n", replica_id)
						votes := int(atomic.AddInt32(&received_votes, 1))

						if votes*2 > int(node.node_meta.n_replicas) { // won the Election
							node.ToLeader()

							return
						}

					}

				}

			} else {

				// log.Printf("\nError in requesting vote from replica %v: %v", replica_id, err.Error())

			}

			node.raft_node_mutex.Unlock()

		}(node, client_obj, replica_id)

		replica_id++

	}

	go node.RunElectionTimer() // begin the timer during which this candidate waits for votes
}
```
<br>
<b>RequestVote()</b> is an rpc called by candidate node to ask other nodes to grant it vote. If the received term(in.Term) is greater than the node's term then it changed to a follower with that updated term. If the received term is lesser than the node's term then the vote request is rejected and the node's term is sent back to the candidate node to update it's term and become a follower. Also it checks if the candidate's log is as up to-date as it's log, if it is not vote request is rejected. If it satisfies all these conditions then vote request is granted. 

```
func (node *RaftNode) RequestVote(ctx context.Context, in *protos.RequestVoteMessage) (*protos.RequestVoteResponse, error) {

	// log.Printf("\nIn RequestVote. RWMutex write locked = %v\n", mutexasserts.RWMutexLocked(&node.raft_node_mutex))
	node.raft_node_mutex.Lock()

	latestLogIndex := int32(-1)
	latestLogTerm := int32(-1)

	if logLen := int32(len(node.log)); logLen > 0 {
		latestLogIndex = logLen - 1
		latestLogTerm = node.log[latestLogIndex].Term
	}

	log.Printf("\nReceived term: %v, My term: %v, My votedFor: %v\n", in.Term, node.currentTerm, node.votedFor)
	log.Printf("\nReceived latestLogIndex: %v, My latestLogIndex: %v, Received latestLogTerm: %v, My latestLogTerm: %v\n", in.LastLogIndex, latestLogIndex, in.LastLogTerm, latestLogTerm)

	// If the received message's term is greater than the replica's current term, transition to
	// follower (if not already a follower) and update term.
	if in.Term > node.currentTerm {
		node.ToFollower(in.Term)
	}

	// If ToFollower was called above, in.Term and node.currentTerm will be equal. If in.Term < node.currentTerm, reject vote.
	// If the candidate's log is not atleast as up-to-date as the replica's, reject vote.
	if (node.votedFor == in.CandidateId) ||
		((in.Term == node.currentTerm) && (node.votedFor == -1) &&
			(in.LastLogTerm > latestLogTerm || ((in.LastLogTerm == latestLogTerm) && (in.LastLogIndex >= latestLogIndex)))) {

		node.votedFor = in.CandidateId

		log.Printf("\nGranting vote\n")
		node.persistToStorage()
		node.raft_node_mutex.Unlock()
		return &protos.RequestVoteResponse{Term: in.Term, VoteGranted: true}, nil

	} else {

		log.Printf("\nRejecting vote\n")
		node.raft_node_mutex.Unlock()
		return &protos.RequestVoteResponse{Term: in.Term, VoteGranted: false}, nil

	}

}
```



