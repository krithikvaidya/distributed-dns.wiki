# LOG REPLICATION

  

## LOG

  

Logs are organised such that each entry has the term which is used to detect inconsistencies, command to be executed on the state machine, and the id of the client which created it. Logs can be used to restore the state machine to or from a particular state. All the node’s logs are identical during the normal working of the state machine. When the client makes a request, the leader places it in its log and then replicates it among all the connected nodes. Each node keeps track of the latest log index and every clients latest operation (this is done so that the server has linearizable semantics). Once all the nodes have replicated it, the leader acknowledges the clients request.

  
```go
message  LogEntry {
	
	int32  term = 1;

	repeated  string  operation = 2; // [POST/PUT/DELETE/NO-OP] [<id, optional>] [<value, optional>]

	string  clientid = 3; // track which client made this entry

}
```
  

## Replicating log entries

Log entries are replicated when the node’s log is out of sync with that of the leader. When the leader sends an *AppendEntries RPC* to the node. If the nodes does not have a *prevLogIndex* number of entries and the *prevLogTerm* does not match then it replies with false. The leader handles inconsistencies by forcing the followers' logs to duplicate its own. This means that conflicting entries in follower logs will be overwritten with entries from the leader’s log. The leader when it recognises that the node’s response is false, it decreaments the nextIndex for this particular node and retries the *AppendEntriesRPC* (recursively calls itself till *prevLogTerm* matches). When the nextIndex matches then we remove the conflicting entries and append the leader’s log entries.

  
```go
if response.Success == false {
	
	if node.state != Leader {

		log.Printf("\nReturning false in LeaderSendAE because: node.state != Leader\n")

		return  false

	}

	if response.Term > node.currentTerm {

		node.ToFollower(response.Term)

		log.Printf("\nReturning false in LeaderSendAE because: response.Term > node.currentTerm\n")

		return  false

	}

	// will reach here if response.Term <= node.currentTerm and response.Success == false

	// decrement nextIndex and retry the RPC, and keep repeating until it succeeds

	node.nextIndex[replica_id]--

	var  entries []*protos.LogEntry

	for  i := msg.PrevLogIndex; i <= upper_index; i++ {

		entries = append(entries, &node.log[i])

	}

	prevLogIndex := int32(msg.PrevLogIndex - 1)

	prevLogTerm := int32(-1)

	if prevLogIndex >= 0 {

		prevLogTerm = node.log[prevLogIndex].Term

	}

	new_msg := &protos.AppendEntriesMessage{

	Term: node.currentTerm,

	LeaderId: node.node_meta.replica_id,

	PrevLogIndex: prevLogIndex,

	PrevLogTerm: prevLogTerm,

	LeaderCommit: node.commitIndex,

	Entries: entries,

	LeaderAddr: node.node_meta.nodeAddress,

	LatestClient: node.node_meta.latestClient,

}

return node.LeaderSendAE(replica_id, upper_index, client_obj, new_msg)
```
  

## AppendEntriesRPC

These are initiated by the leader to each of the followers when a client sends a message and it has to be replicated or when the leader sends *heartBeats*.

  

We first check if the Node’s leader term is greater than the request received. It can be the case that sometimes the leader crashed and restarted and assumed it is still the leader and starts sending RPCs, so this is to avoid that. Next if the node is still in the candidate state we transition it to a follower state. This happens when another node has won the election and this node has to step down.

  
  
```go
if node.currentTerm > in.Term {
	
	node.raft_node_mutex.Unlock()

	return &protos.AppendEntriesResponse{Term: node.currentTerm, Success: false}, nil

} else  if node.currentTerm < in.Term {

	// current term is lesser than received term, we transition into being a follower and reset timer and update term

	node.ToFollower(in.Term)

} else  if (node.currentTerm == in.Term) && (node.state == Candidate) {

	// the election for the current term has been won by another replica, and this replica should step down from candidacy

	node.ToFollower(in.Term)

}
```
  
  

We reset the election timer once we’ve made sure that the node that made this request is the leader. We copy the leader's address so that if a client contacts a node which isn't the leader then it can send it the leader's address.
```go
node.electionResetEvent <- true

node.node_meta.leaderAddress = in.LeaderAddr
```
  
  

Now comes the point where we copy the leaders log with the new client requests.

Raft maintains the following properties, which together constitute the *Log Matching Property*:

* If two entries in different logs have the same index and term, then they store the same command.

* If two entries in different logs have the same index and term, then the logs are identical in all preceding entries.

We do that we need to make sure that the node’s log’s current index and the value at that index are identical to that of the leaders log (this means that all the log entries are identical to the leader), once this is certain we can start to check if the entries we wanna append are already added. If they arent we can go ahead and do that.
``` go
if (in.PrevLogIndex == int32(-1)) || ((in.PrevLogIndex < int32(len(node.log))) && (node.log[in.PrevLogIndex].Term == in.PrevLogTerm)) {

	//log.Printf("\nin.PrevLogIndex : %d, in.PrevLogTerm : %d\n", in.PrevLogIndex, in.PrevLogTerm)

	logIndex := int(in.PrevLogIndex + 1)

	entryIndex := 0

	for ; (entryIndex < len(in.Entries)) && (logIndex < len(node.log)); logIndex++ {
	
		// we start from prevlogindex and try to find the first mismatch, if any

		if node.log[logIndex].Term != in.Entries[entryIndex].Term {

			break

		}

		entryIndex++

	}

	// at this point, logIndex has either reached the end of the log (or the first conflicting entry), and/or entryIndex has reached the end

	// of the message's entries. if entryIndex has reached the end, it means that there is nothing new to add to the candidate's log.

	flag := false

	for ; entryIndex < len(in.Entries); entryIndex++ {

	flag = true

		if logIndex == len(node.log) {
		
			// add new entry to log

			log.Printf("\nAdd new entry to logs\n")

			node.log = append(node.log, *in.Entries[entryIndex])

		} else {
		
			// overwrite invalidated log entry

			log.Printf("\nOverwrite invalidated log entry\n")

			node.log[logIndex] = *in.Entries[entryIndex]

		}

		logIndex++

	}

  ```

If we’ve added entries so now we make it persist by writing to the disk. After this if the *leaderCommit* is greater than node’s *Commit Index* then it updates the *Commit Index* and apply these entries to the state machine.

  

In *appendEntries* we also update *trackMessage* of those clients which were in the messages committed. We do this to add the linear semantics functionality.

  
```go
for  i := node.commitIndex + 1; i <= in.LeaderCommit && i < int32(len(node.log)); i++ {
	
	node.trackMessage[node.log[i].Clientid] = node.log[i].Operation //Updates the trackMessages for each client to the latest operation

}

if in.LeaderCommit < int32(len(node.log)-1) {

	node.commitIndex = in.LeaderCommit

} else {

	node.commitIndex = int32(len(node.log) - 1)

}

node.commits_ready <- (node.commitIndex - old_commit_index)
```