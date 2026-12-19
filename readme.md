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
