"""Run directly to exercise a second Python process without Hedloom installed."""

import subprocess
import sys

from hedloom_control import connect, serve


def main():
    if len(sys.argv) == 2:
        with connect(sys.argv[1]) as client:
            client.execute("events.append('connected')")
            print(client.json("events"))
        return

    events = []
    with serve(bindings={"events": events}) as server:
        subprocess.run([sys.executable, __file__, str(server.socket_path)], check=True)
    assert events == ["connected"]


if __name__ == "__main__":
    main()
