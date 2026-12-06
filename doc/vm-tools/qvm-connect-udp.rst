==================
qvm-connect-udp(1)
==================

NAME
====
qvm-connect-udp - forward a local UDP port to a UDP port in another qube

SYNOPSIS
========
| qvm-connect-udp [--bind ADDRESS] [--max-senders N] [LOCALPORT]:QUBE:PORT

DESCRIPTION
===========
Listen on ADDRESS:LOCALPORT and forward the datagrams to 127.0.0.1:PORT in
QUBE, using the qubes.ConnectUDP+PORT service, and send the replies back to
the sender they answer. If LOCALPORT is empty, PORT is used. If QUBE is
empty, the qrexec policy chooses the target. No NetVM is needed for this.

All senders share one qrexec call, which the first datagram starts. Each
sender (address and port) gets its own source port in QUBE, so the service
there can tell the senders apart. A sender that sends and receives nothing
for 60 seconds loses its place. When every place is taken, a new sender
gets the place of the sender that has been quiet the longest, if that one
has been quiet for at least a second. Otherwise the datagram is dropped.

When the call ends, the next datagram starts a new one. If the policy
refuses the call, qvm-connect-udp exits.

UDP on the loopback interface drops a datagram when the receiving socket's
buffer is full, and qrexec delivers datagrams in bursts. So in both qubes
the forwarder checks how full the receiving socket is (sock_diag) and waits,
for at most 250 ms, until the datagram fits.

Datagrams of one size in a row go to a local receiver as one UDP
segmentation message, which the receiving socket splits into the original
datagrams. A program that enabled the UDP_GRO socket option instead gets
such a run in one read, as it would from a network card.

OPTIONS
=======
--bind ADDRESS
    Listen on ADDRESS instead of 127.0.0.1, for example 0.0.0.0 for all IPv4
    addresses or :: for all addresses. Anyone who can reach the address can
    use the forwarder. Replies leave from the address the kernel chooses for
    the sender.

--max-senders N
    Forward for at most N senders at a time, from 1 to 4096. The default is
    256. QUBE needs a free source port for each. A client that uses a new
    source port for each query, as most DNS resolvers do, takes a place per
    query, so the default handles about 256 new senders a second.

EXAMPLE
=======
To let ``work`` use a DNS resolver listening on 127.0.0.1:53 in ``resolver``,
put this rule in ``/etc/qubes/policy.d/30-connect-udp.policy`` in dom0::

    qubes.ConnectUDP +53 work resolver allow

Then run in ``work``::

    qvm-connect-udp 1053:resolver:53

and query it with ``dig @127.0.0.1 -p 1053 example.org``. This forwards UDP
only, not DNS over TCP.

POLICY
======
The default policy denies qubes.ConnectUDP. Allow only the port needed: a
wildcard argument would expose every UDP service on 127.0.0.1 in the
target. The policy is checked once per call, not once per sender. An ``ask``
rule prompts when a call starts, and a target of ``@dispvm`` starts one
disposable for all senders of the call.

WIRE FORMAT
===========
Each datagram is a frame: a 4-byte association id and a 2-byte payload
length, both in network byte order, then the payload, at most 65507 bytes.
The listener does not use an id again within a call, and drops replies for
an association it has dropped. Id 0 is for control: its 4-byte payload is
the id of an association the listener has dropped, and the service then
closes that association's socket. The service keeps at most 4096
associations per call. The destination port comes only from the service
argument.
