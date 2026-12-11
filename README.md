# Assignment 2: Multithreaded Chat Application

This is a multithreaded UDP chat server and client written in C for ELEC50014 Software Systems Assignment 2. It supports all core sections of the assignment (the chat commands, history at connection, and removal of inactive clients) and uses the two-terminal interface for the client. It also adds two extensions: **chat rooms** and **reconnection with state preservation** (saved to a text file so it survives a server restart).

## Build and run

From the `A2` directory, compile both programs:

```
gcc chat_server.c -o chat_server
gcc chat_client.c -o chat_client
```

Both programs also compile cleanly with `-Wall -Wextra`. On some older Linux systems, add `-pthread` to each command.

Start the server in one terminal:

```
./chat_server
```

It prints `Server is listening on port 12000`. If another server is already using that port, it reports an error and exits.

Start a client in a second terminal:

```
./chat_client
```

The client prints the name of its own chat log, for example `tail -f iChat_4821.txt`. Run that command in a third terminal to watch incoming messages live. You type commands in the client's terminal, and the chat appears in the `tail` terminal. Each client writes to its own `iChat_<pid>.txt`, so several clients can run from the same directory without their logs mixing. The log files are created automatically, and you can remove them afterwards with `rm -f iChat_*.txt`. The server keeps saved user state in `saved_states.txt`, which it also creates itself. Delete that file to start with no saved state.

To try the examples below, start the server and two clients (each with its own `tail` terminal).

## Core features

### 1. Connecting and broadcasting

`conn$` joins the chat under a name. `say$` sends a message to everyone in the chat, including you.

In client 1:

```
conn$ Alice
```

In client 2:

```
conn$ Bob
say$ Hello everyone!
```

Alice's log shows `Hi Alice, you have connected to the chat`. Both logs then show `Bob: Hello everyone!`.

### 2. Private messages

`sayto$` sends a message to one named client only.

In client 1:

```
sayto$ Bob How are you?
```

Only Bob's log shows `Alice: How are you?`. Alice's log does not change.

### 3. Muting

`mute$` stops messages from a client reaching you, and `unmute$` restores them. Neither command sends a reply. The effect shows in later messages.

In client 1:

```
mute$ Bob
```

In client 2:

```
say$ Can you hear me?
```

Then in client 1:

```
unmute$ Bob
```

And in client 2:

```
say$ How about now?
```

`Can you hear me?` appears only in Bob's log. `How about now?` appears in both logs.

### 4. Renaming

`rename$` changes your chat name. Later messages use the new name.

In client 1:

```
rename$ Alice123
say$ New name
```

Alice's log shows `You are now known as Alice123`, and both logs then show `Alice123: New name`.

### 5. Disconnecting

`disconn$` leaves the chat. The client prints `Disconnected. Bye!` in its own terminal and exits. Pressing Ctrl-D in the client has the same effect, because the client sends `disconn$` before exiting.

### 6. Kicking (admin only)

The admin client is a normal client started on port 6666. It does not need to connect before using `kick$`.

```
./chat_client 6666
kick$ Bob
```

Bob's client prints `You have been removed from the chat` and exits. Every remaining client's log shows `Bob has been removed from the chat`. `kick$` from any other port is ignored.

### 7. History at connection

A client that connects is sent the last 15 `say$` broadcasts in the `General` room, oldest first, right after the welcome message. To see this, send a few `say$` messages, then start a new client and connect. Its log begins with the welcome message followed by those messages. Private messages are not part of the history.

### 8. Removal of inactive clients

The server pings any client that has sent nothing for 300 seconds. A normal client answers the ping silently, so nothing appears on screen and the client stays connected. A client that does not answer within 10 seconds is removed. It is told `You have been removed for inactivity`, and the server prints `<name> was removed for inactivity`.

To see this quickly, lower `INACTIVE_THRESHOLD` and `PING_TIMEOUT` at the top of `chat_server.c` (for example to 15 and 5) and rebuild. Connect a client and leave it idle: it stays connected. Then connect another client and stop it with Ctrl-C. About 20 seconds after its last message, the server reports that it was removed.

## Extensions

### Chat rooms

Every client starts in the room `General`. Broadcasts made with `say$` reach only the people in the same room, and each room keeps its own 15-message history.

| Command | Effect |
|---|---|
| `create$ <room>` | Create a new room |
| `join$ <room>` | Move into a room. Its recent history is replayed to you |
| `leave$` | Return to `General` |
| `room$` | List all rooms |

With Alice and Bob connected:

```
create$ games      (Alice)
join$ games        (Alice)
say$ anyone here?  (Alice)
say$ hello         (Bob)
```

Alice's log shows `Room games created`, `You joined room games` and `Alice: anyone here?`, but not `Bob: hello`, because Bob is still in `General`. If Bob runs `join$ games`, his log shows `You joined room games` followed by `Alice: anyone here?` from the room's history.

`sayto$` works like a direct message and reaches its recipient whatever room either of you is in. An admin `kick$` is announced to everyone. Up to 32 rooms can exist, and room names can be up to 49 characters. Creating a room that already exists, or joining one that does not, gets an error reply.

### Reconnection with state preservation

When a client leaves (with `disconn$`, Ctrl-D, an admin kick, or removal for inactivity), the server saves their mute list under their name. When a client later connects with the same name, those mutes are restored. Saved state is written to `saved_states.txt` and loaded when the server starts, so it also survives a server restart.

With Alice and Bob connected:

```
mute$ Bob          (Alice)
disconn$           (Alice)
```

Start a new client and connect as Alice again, then:

```
say$ can you hear me?   (Bob)
```

The message does not appear in Alice's log, because her mute of Bob was restored. The same works after restarting the server: connect Bob first, then Alice.

**How it works**

- Saved state is kept in its own linked list rather than in the client list, because a client's node is freed when they leave. The list is protected by the same lock as the client list, so no extra lock is needed.
- Mutes are stored by address while a client is connected, but a reconnecting client gets a new port. So mutes are converted to **names** when saving and back to **addresses** when restoring.
- If Alice muted Bob and Bob reconnects, Alice's mute is updated to Bob's new address, so it still applies.
- If Alice muted Bob and Bob left before Alice did, Bob's name is still found through his own saved entry.
- `saved_states.txt` uses one value per line (`USER <name>`, `MUTE <name>`, `END`). It is rewritten in full whenever saved state changes: the server writes to a temporary file and then renames it, so a crash mid-write never leaves a half-written file.

**Limits**

- Mutes are restored by finding the muted user among the clients currently connected. If a user reconnects (including after a server restart) before someone they had muted, that mute is not restored.
- The room a user was in is not saved, so a reconnecting user starts in `General`.
- History replayed on reconnection is not filtered by the restored mutes.
- Identity is the chat name alone. Anyone who connects as `Alice` receives Alice's saved state.

## How it works

- **Threads.** The server's main thread receives packets and starts one detached worker thread per request. A separate monitor thread checks for inactive clients once per second. The client has a sender thread and a listener thread.
- **Synchronisation.** The client list (which also covers the room list and saved state) and the room histories each have a reader–writer lock, and the inactivity heap has a mutex. When a thread needs more than one, it always takes the client-list lock first, so they cannot deadlock.
- **Inactivity monitor.** A min-heap, stored as a growable array, orders clients by when the monitor next needs to act on them: 300 s after their last request, or 10 s after a ping. The top of the heap is therefore always the next client due. The monitor checks it and updates it under a single lock, so a late ping reply cannot slip in between.
- **Client log.** Each client writes to its own `iChat_<pid>.txt` and flushes after every message. It ignores any packet that does not come from the server.
- **`udp.h`.** Socket errors are now reported, and the end-of-session messages are defined once for both programs.

## Invalid input and limits

- Unknown commands, commands sent before `conn$`, and commands naming someone who is not connected are ignored.
- Messages are limited to 1,023 bytes and names to 49 characters. Each client can mute up to 32 others.
- UDP can lose packets. If a client's `disconn$` is lost, the server still removes that client after the inactivity timeout.

## Source files

`chat_server.c` contains the server: the client list, the command handlers, the chat rooms and their histories, saved user state, the inactivity heap and the monitor thread.

`chat_client.c` contains the client: the sender and listener threads and the chat log.

`udp.h` contains the UDP socket helpers shared by both programs.
