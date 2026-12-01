# Slurm Observatory

A self-hosted dashboard for the Slurm clusters you use: your jobs, your group's GPU use, the GPUs free in your accounts, storage, and recent job history, one tab per cluster.

It reads through SSH connections you already opened, so it never handles a password or MFA code. Python standard library only: no build step, no database, no API keys.

## What it shows

- **Your jobs.** Running and pending, with GPUs, nodes, elapsed time, and pending reasons.
- **Group GPU activity.** Every running GPU job charged to your group's Slurm accounts, grouped by person, with GPU types and nodes. Set `DASHBOARD_GROUP`.
- **Free GPUs in your accounts.** Total, used, and free per account and partition, plus your own share.
- **Storage.** Your quotas, and a ranking of group members by bytes or file count.
- **Spending.** Per-member spending against the group budget, on clusters that bill.
- **Recent activity.** The last day of your jobs from `sacct`, with failures counted.

Job, node, and GPU-activity panels use standard Slurm commands (`squeue`, `scontrol`, `sacctmgr`, `sacct`) and work on any Slurm cluster. Account allocations, storage rankings, and spending read UW Hyak's site tools (`hyakalloc`, `hyakstorage`, `hyakusage`). Clusters without those tools show a notice in those panels, and the rest works.

## How it works

- The server sends a small Python script (`collect.py`) over SSH to each cluster's login node every 2 minutes. The script runs read-only, time-limited Slurm queries and prints JSON.
- The browser polls the server every 5 seconds and never touches the cluster.
- A failed refresh keeps the last good reading on screen, labeled as delayed with its age. Stale numbers are never shown as fresh.
- Snapshots are cached to disk, so a restart shows the last reading right away. If the disk fills, polling continues in memory.
- Storage and spending reports are slow, so they run only when you click Refresh.

## Run it

Requirements: Python 3.8+ and OpenSSH on the machine running the server. Python 3.6+ on the cluster login nodes.

1. Add connection sharing for each cluster to `~/.ssh/config`:

   ```sshconfig
   Host klone
       HostName klone.hyak.uw.edu
       User YOUR_USER

   Host klone tillicum
       ControlMaster auto
       ControlPath ~/.ssh/control/%C
       ControlPersist yes
       ServerAliveInterval 30
   ```

2. Log in once per cluster in your terminal, answering any password or MFA prompt:

   ```sh
   mkdir -p -m 700 ~/.ssh/control
   ssh -MNf klone
   ```

3. Start the server:

   ```sh
   DASHBOARD_CLUSTERS=klone,tillicum DASHBOARD_GROUP=mylab python3 server.py
   ```

Open http://127.0.0.1:8765. The dashboard only reuses open connections. It never starts a login. After a cluster reboot or network loss, log in again.

## Run it on an always-on machine

Run the server on a lab desktop or small server so it keeps watching while your laptop sleeps. If you use [compute-gateway](https://github.com/aditya0shah/compute-gateway), point the dashboard at its `hub` helper, which already holds the cluster connections:

```sh
DASHBOARD_BACKEND=hub DASHBOARD_CLUSTERS=klone,tillicum DASHBOARD_GROUP=mylab python3 server.py
```

To start on boot with systemd, edit [deploy/slurm-observatory.service](deploy/slurm-observatory.service) and copy it to `~/.config/systemd/user/`:

```sh
systemctl --user daemon-reload
systemctl --user enable --now slurm-observatory.service
loginctl enable-linger "$USER"   # start without a desktop login
```

The service restarts on its own. Cluster logins after a reboot still need you.

To view the dashboard from your laptop, forward the port (`ssh -L 8765:127.0.0.1:8765 your-hub`), or bind to a private VPN address such as Tailscale with `DASHBOARD_BIND`. The dashboard has no login of its own, so never bind it to a public address.

## Configuration

| Variable | Default | Purpose |
| --- | --- | --- |
| `DASHBOARD_CLUSTERS` | required | Comma-separated SSH aliases, one tab each. `name=alias` shows `name` but connects to `alias`. |
| `DASHBOARD_GROUP` | empty | Your group's Slurm account. Matches `GROUP` and site variants such as `gpu-a40-GROUP`. Turns on group panels. |
| `DASHBOARD_GPU_CLASSES` | empty | Show only these GPU classes, such as `a40,l40s,h200`. Empty shows every class. |
| `DASHBOARD_BACKEND` | `ssh` | `ssh`, or `hub` to run through compute-gateway's helper |
| `DASHBOARD_HUB` | `~/.local/bin/hub` | Helper path for the `hub` backend |
| `DASHBOARD_BIND` | `127.0.0.1` | Listen address |
| `DASHBOARD_PORT` | `8765` | HTTP port |
| `DASHBOARD_ORIGIN` | from bind and port | Browser origin allowed to trigger refreshes |
| `DASHBOARD_EXTRA_ORIGINS` | empty | More allowed origins, such as a Tailscale hostname |
| `DASHBOARD_STATE` | `~/.local/state/slurm-observatory` | Snapshot cache |

## Reading the numbers

- GPU and CPU counts are allocations from the scheduler, not measured utilization.
- Free GPUs in an account do not guarantee a start. Memory, job size, QoS, and scheduler policy also apply.
- Group activity shows jobs charged to your group's accounts, not ownership of particular GPUs. Checkpoint (preemptible) jobs are counted separately.
- Storage percentages divide each member's usage by the group's used storage. Source values are rounded.
- Spending counts jobs by end date, so running jobs may be missing.

## Security

- Every cluster query is read-only. The dashboard never submits or cancels jobs, scans directories, or asks for credentials.
- Refresh requests need a same-origin custom header, so another website can't trigger cluster queries from your browser.
- The cache is written with mode 600.

## Checks

```sh
python3 -m unittest discover -s tests
node --check static/app.js
node tests/frontend.cjs
```

## Optional: SSH over a VPN with a small packet size

Some VPN paths drop large TCP segments, which stalls SSH on small transfers. [deploy/tailnet-ssh-proxy.py](deploy/tailnet-ssh-proxy.py) listens on a VPN address and forwards to the local OpenSSH server with TCP segments capped at 1024 bytes. OpenSSH still handles encryption, authentication, and host keys. The dashboard server caps its own segments the same way.

```sh
python3 deploy/tailnet-ssh-proxy.py --bind YOUR_VPN_IP --port 2222
```

## License

MIT
