"""server.py - the relay ("Speedify server"). Run it on a VPS.

It listens on one UDP port per link, reassembles the bonded stream, opens the
real TCP connection to the destination the client asked for, and bonds the
replies back over all links.

  python server.py --ports 6001 6002 --key mysecret
"""
import argparse
import asyncio
import os

from bond import Link, LinkProtocol, Mux, Session


class ServerConn:
    def __init__(self, mux, sid):
        self.writer = None
        self.pending = []
        self.got_target = False
        self.session = Session(mux, sid, self.on_data, self.on_close)

    def on_data(self, d):
        if not self.got_target:             # first chunk = "host:port" of the destination
            self.got_target = True
            asyncio.ensure_future(self.connect(d.decode(errors="replace")))
            return
        if self.writer is None:
            self.pending.append(d)
        else:
            self._write(d)

    def _write(self, d):
        if d == b"":
            try:
                self.writer.write_eof()
            except Exception:
                self.writer.close()
        else:
            self.writer.write(d)

    async def connect(self, spec):
        s = self.session
        try:
            host, port = spec.rsplit(":", 1)
            reader, writer = await asyncio.open_connection(host, int(port))
        except Exception:
            s.send_fin()
            return
        self.writer = writer
        for d in self.pending:
            self._write(d)
        self.pending.clear()
        try:
            while not s.closed:
                await s.wait_space()
                data = await reader.read(65536)
                if not data:
                    break
                s.send(data)
        except Exception:
            pass
        s.send_fin()

    def on_close(self):
        if self.writer:
            self.writer.close()


async def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    ap.add_argument("--listen", default="0.0.0.0")
    ap.add_argument("--ports", type=int, nargs="+", required=True,
                    help="one UDP port per client link")
    ap.add_argument("--key", default=os.environ.get("BOND_KEY", "change-me"),
                    help="pre-shared key (or set the BOND_KEY environment variable)")
    ap.add_argument("--mode", choices=["speed", "redundant"], default="speed")
    ap.add_argument("--stats", type=float, default=0, help="print per-link stats every N sec")
    args = ap.parse_args()

    loop = asyncio.get_running_loop()
    links = [Link(i, "port%d" % p, connected=False) for i, p in enumerate(args.ports)]
    mux = None

    def new_session(sid):
        return ServerConn(mux, sid).session

    mux = Mux(links, args.mode, args.key, b"S", on_new_session=new_session)
    for i, p in enumerate(args.ports):
        await loop.create_datagram_endpoint(lambda i=i: LinkProtocol(mux, i),
                                            local_addr=(args.listen, p))
    mux.start(args.stats)
    print("server ready on UDP", args.ports, flush=True)
    await asyncio.Event().wait()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
