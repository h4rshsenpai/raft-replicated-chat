# Distributed Chat

Fault-tolerant distributed chat: three servers, per-room sequencers, replicated durable logs, 

deduplicated retries, session resumption, and failover without sequence reuse.

Course project for (CS3.401) Distributed Systems. WIP.

## Overview

Three chat servers keep replicated logs for each chat room. Each room has one owner server that 

assigns sequence numbers, which define the order of messages in that room. A message is acknowledged 

only after enough servers have saved it to disk. Clients attach unique IDs to messages so retries 

never create duplicates, and reconnecting clients can ask for everything after the last sequence 

number they received. If a server fails, another server takes over its rooms without reusing any 

committed sequence number.

## Goals

- Per-room total ordering of messages
- Acknowledge messages only after majority durable replication
- Batch log writes for higher through-put
- Deduplicate client retries for message indempotency 
- Let reconnecting clients resume from their last received sequence number
- Recover room ownership after a server failure
- Demonstrate retries, disconnection, and failover, and report delivery latency and recovery time

- (undecided) Load-balance room ownership on failback

## Status

Design phase.

## Setup and usage

To be added.
