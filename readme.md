we're implementing dapper, 
and the app is going to be a 
simple search engine (this 
enables distributed tracing 
at its peak)
the search engine is going to be very simple though, maybe just a levenshtein algo/fuzzy search but thats about it . 

ill attach the diagram for the search engine over here :
<img width="892" height="597" alt="image" src="https://github.com/user-attachments/assets/e6d654b3-37f9-4ec9-a693-3b20cc48e4a1" />



how dapper fits in/around our demo app:
<img width="622" height="858" alt="image" src="https://github.com/user-attachments/assets/0ba49531-d4e0-4e68-9a1b-b59c5cfb1e16" />


---


about the http_client and the http_server:

-> http_client records the client-side events of an RPC span:
- Client Send
- Client Recv

-> http_server records the server-side events of that same RPC span:
- Server Recv
- Server Send

-> Both produce partial records with the same TraceID and SpanID.

-> Each process writes its records to its own local log.

-> The daemon and collector gather those records centrally.

-> The storage/query layer combines records sharing the same span identity and reconstructs the distributed trace using ParentID.

---


note: why do we convert traceID in collector/sampler to 8 bytes before hashing? because hash functions operate on bytes, not directly go integers

also, in the same file, 
Why hash instead of generating a random number?
Because we want deterministic sampling.
If we generated a random number every time ShouldCollect() was called, the same trace could be sampled differently across different calls.
hashing would solve this

The same input always produces the same hash.

This is particularly useful in distributed tracing because different services processing the same trace can independently arrive at the same sampling decision.


---



checkpoint 1

---



ui handler exposes:
# retrieve a trace, for example:
curl http://localhost:8080/api/traces/12345

# discover traces from a time range:
curl "http://localhost:8080/api/traces?start=2026-12-22T10:00:00Z&end=2026-12-22T11:00:00Z&limit=50"



---


for dapperd/main.go : One limitation to remember: the daemon discovers log files at startup. Files created afterward won't automatically be discovered by this implementation.
Solution : Before integration testing: Add periodic file discovery so newly created log files are picked up automatically.
One additional concern: file rotation and truncation. We'll need to handle those too, otherwise offsets can become invalid.


---


One limitation for the loadgen we built (loadgen/main:)  this is a fixed-request-count load generator, not a constant requests-per-second generator.

---


update: we fixed the file discovery live in daemon (by regularly polling and asking), but one issue still persists: one limitation for this pass: if a file is renamed during rotation, its unread tail can still be missed. We'll address draining renamed files separately rather than pretending path-based tracking solves that.

---

NOTE: NewHandler accepts an optional span callback so the outgoing HTTP client spans can be recorded too. When wiring cmd/search/main.go, pass the same recording callback used by the server middleware.

---
