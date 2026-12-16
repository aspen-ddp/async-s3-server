# async-s3-server

A Scala 3 library that implements the S3 protocol on top of Scala `Future`s. It is independent of both the storage
backend (supplied through a storage interface) and the HTTP server carrying the traffic, so other Scala projects can
put an S3 front end on their own storage.

The build has two modules: `core`, which holds the server-agnostic HTTP types and the S3 protocol logic and has no
server dependencies, and `netty`, an adapter that serves `core` over Netty.
