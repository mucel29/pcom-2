# Communication Protocols - HW2
#### Asavoae Cosmin-Stefan, 321CD

<br>

<!-- TOC -->
* [The application protocol](#the-application-protocol)
  * [Framing](#framing)
  * [Encode / Decode](#encode--decode)
  * [Connecting a new client](#connecting-a-new-client)
  * [Sending a subscribe / unsubscribe request](#sending-a-subscribe--unsubscribe-request)
* [Sockets and multiplexing](#sockets-and-multiplexing)
* [Wildcards](#wildcards)
* [Personal Notes _(Feedback)_](#personal-notes-_feedback_)
<!-- TOC -->

<br>


## The application protocol

### Framing

The protocol uses the following framing structure, when used over `TCP`

```
0     1     2     3     4     5     6     7     8           .....
+-----+-----+-----+-----+-----+-----+-----+-----+---------------->
|    Len    |     Source Address    |  S Port   |   Message .....  
+-----+-----+-----+-----+-----+-----+-----+-----+---------------->
|                    HEADER                     |   PAYLOAD .....
```

> When used over `UDP`, the server only decodes the message, without reading any `header`

### Encode / Decode

> The encoding / decoding logic is implemented inside `message.c`.
> 
> A simplified decode flow:
> * `TCP` only:
>   * Read 8 bytes, representing the header
>   * The first 2 bytes are the `length` of the payload, read the payload
>   * Add the `source address` and `port` into the message to be decoded 
> * Read the first 50 bytes as the `topic` of the message. _(add the null terminator if not present)_
> * Read the next byte as the `data type`
> * Parse the message `payload` as the assignment doc suggests
> 
> For encoding, the steps should be the same but in reverse.

### Connecting a new client

> Because a new connection and `client ID` exchange needs to happen quickly, the client sends a raw `TCP` message containing 10 bytes representing their `ID`.
> 
> The server when accepts the connection, immediatly waits for this message and reads the `ID`. Here the `ID` is compared against the active users / registered users. 

> A context using the socket is saved only after verifying that the provided `ID` is not in use at that time.

> This is the only place where the communication between client and server is done through `raw` messages. After the `ID` exchange, all messages are sent in the format mentioned above. 

### Sending a subscribe / unsubscribe request

> Let's say that the client receives the following command
> ```
> subscribe upb/*/pressure
> ```
> The client builds a message with the `topic` equal to `upb/*/pressure`, the `data type` set to `INT` and the payload is a boolean value: `1` for subscribe and `0` for unsubscribe
> The server then parses this message and saves the new topic subscription into its `database`

> For details about the database, consult `pubsub.h` as the defined structures are self-explanatory

<br>

## Sockets and multiplexing

> The server creates 2 sockets: `sock_udp` for accepting updates from the `publishers` and `sock_tcp` for listening for incoming connection requests from the `clients`.
> 
> For each new `client` a `context` with the `client`'s `ID`, `IP`, `PORT` and tcp socket `fd` is created
> 
> All sockets are added into an `epoll` for multiplexing IO.
 
> For this project I went with blocking sockets, as the messages are rather small and doesn't affect the test results. This also simplifies the transmission implementation, as to not have to keep track of send / receive buffers when working.

> I used `epoll` instead of `poll` or `select` because that's what I've used while solving an assignment for the `Operating Systems` course and that's what I'm comfortable with. _(also stolen a lot of the boilerplate from it)_ 

<br>

## Wildcards

> The wildcard matching logic is found in `match_topic` inside `pubsub.c`

> The algorithm splits the `topic` (the topic of the `UDP` message, _full length_) and the `query` (subscribed topic, _might contain wildcards_) into `subtopics` and `subqueries`
> 
> The matching logic is as follows: 
> * If both `topic` and `query` are empty `0`, there's no more matching to be done, they are equal
> * If the `topic` is empty and `query` is `*`, it's a match, because the `*` matched everything before
> * if the `topic` and `query` are equal, it's a match
> * Get the `subtopic` and `subquery` _(the part before the first `/`)_
>   * If the `subquery` is `+`, try to match the rest of `topic` and `query` _(recursive call)_
>   * If the `subquery` is `*`:
>     * Get the next `subtopic` and `subquery`:
>     * If they match, try to match the rest _(recursive call)_
>     * If the next `subtopic` is the last, the `*` can't match the `subtopic` as it expects another `subtopic` after that
>       * Try to match the rest of `topic` without skipping the `*` wildcard
>   * If the `subtopic` and `subquery` match, try to match the rest _(recursive call)_

<br>

## Personal Notes _(Feedback)_

> Please note that these are just things I found annoying while solving this assignment and can be skipped

> Some kind of `stdout` / `stderr` forwarding would've helped a lot while dealing with the checker.
> 
> While most of the errors were caught by manually testing the server, some were present only while running the checker _(e.g. `c1_restart`)_.
> 
> Because of this missing feature, most of my time was spent adding file pointers through my functions and `fprint`ing where i thought the problem was.

> A plus in my book is the absence of mininet for this assignment, I could solve it without leaving the comfort of my `Wayland compositor` / `SSH interface`

> The assignment was pretty fun to solve and taught me how to build a barebones `pubsub` server from the ground up _(although a small skeleton would've been welcome)_. I'm giving this assignment a `9/10`