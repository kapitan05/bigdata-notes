# 00 · VM access from uni PC (offline lab)

VM = `vlNN.mini.pw.edu.pl` (NN given at lab; yours was `vl04`). User `vagrant`, pw `vagrant` (sudo same).
VM hostname inside = `node`. Hadoop 3 → NOT the old ports from slides (50070/50075).

## 1. Ports

| Service | Port | URL (inside MINI network) |
|---|---|---|
| SSH | 22 | `ssh vagrant@vlNN.mini.pw.edu.pl` |
| HDFS NameNode UI | 9870 | http://vlNN.mini.pw.edu.pl:9870 |
| HDFS RPC | 8020 | `hdfs://localhost:8020` (from VM) |
| YARN RM | 8088 | http://vlNN.mini.pw.edu.pl:8088/cluster |
| Spark history | 18080 | http://vlNN.mini.pw.edu.pl:18080 |
| Spark app UI (while running) | 4040 | http://vlNN.mini.pw.edu.pl:4040 |
| NiFi (HTTP, no login) | 9443 | http://vlNN.mini.pw.edu.pl:9443/nifi |
| HiveServer2 | 10000 | `beeline -u jdbc:hive2://localhost:10000/ -n vagrant` |
| HBase master UI | 16010 | http://vlNN.mini.pw.edu.pl:16010 |
| HBase Thrift (HappyBase) | 9090 | start: `hbase-daemon.sh start thrift` |
| HBase REST | 8000 | start: `hbase-daemon.sh start rest -p 8000` |
| ZooKeeper | 2181 | – |

## 2. Connect

**On uni PC (MINI network)**: direct, no tunnel.
```bash
ssh vagrant@vl04.mini.pw.edu.pl          # Windows: PowerShell / cmd has ssh; or PuTTY
```
Browser → `http://vl04.mini.pw.edu.pl:9443/nifi`.

**If a port is blocked in browser** → tunnel (run on PC, keep window open):
```bash
ssh -N -L 9443:localhost:9443 -L 9870:localhost:9870 -L 16010:localhost:16010 \
    -L 18080:localhost:18080 -L 8088:localhost:8088 vagrant@vl04.mini.pw.edu.pl
# then browser: http://localhost:9443/nifi
```
**From home (outside MINI)**: `vl04...` does not resolve (NXDOMAIN) → jump via ssh.mini.pw.edu.pl (`Host mini` in ~/.ssh/config):
```bash
ssh -J mini vagrant@vl04.mini.pw.edu.pl                      # shell
# shell + tunnel in ONE session (no -N) -> browser http://localhost:9443/nifi
ssh -J mini -L 9443:localhost:9443 -L 9870:localhost:9870 -L 16010:localhost:16010 \
    -L 8088:localhost:8088 vagrant@vl04.mini.pw.edu.pl
```
- Tunnel connects but pages fail → services down: on VM `sudo bigdata-start`, check `ss -ltn | grep -E ':(9443|9870|16010|8088)\b'` (must list `0.0.0.0:<port>`; `bigdata-status` alone is not proof).
- `-N` = tunnel only, prints nothing (looks frozen; normal). More shells: just open more `ssh -J mini ...` terminals (without `-L`, else "port already in use").

## 3. First 2 minutes on VM
```bash
bigdata-status                    # what runs
sudo bigdata-start                # start all (safe to re-run)
jps                               # NameNode, DataNode, ResourceManager, HMaster, HRegionServer...
hdfs dfsadmin -safemode get       # must be OFF
hdfs dfs -ls /user/vagrant
hbase-daemon.sh start thrift      # for Python HBase
which spark-submit python3; python3 --version; spark-submit --version 2>&1 | grep version
```
Non-login ssh lacks PATH → `bash -lc "..."` or `source ~/.bashrc`.

## 4. Files PC ↔ VM (pendrive → VM, results ← VM)
```bash
# Windows PowerShell, pendrive = E:
scp -r E:\notes vagrant@vl04.mini.pw.edu.pl:~/
scp E:\notes\solutions\prep_notes\sensor_generator vagrant@vl04.mini.pw.edu.pl:~/
# results back to PC
scp -r vagrant@vl04.mini.pw.edu.pl:~/exam .\exam
```
GUI alternative: WinSCP (if installed) – SFTP, host vl04..., port 22.

## 5. Python libs offline (HappyBase)
Prepare at home (any machine with internet; VM = Ubuntu 24.04 → Python 3.12, x86_64; check with `python3 --version`):
```bash
pip download -d wheels --only-binary=:all: --platform manylinux2014_x86_64 \
    --python-version 3.12 --implementation cp happybase
# expected: happybase, thriftpy2 (manylinux wheel), ply, six
```
At the exam pip has no internet → install from those wheels (`pendrive_extras/wheels`):
```bash
python3 -m venv ~/venv
~/venv/bin/pip install --no-index --find-links ~/notes/pendrive_extras/wheels happybase
~/venv/bin/python -c "import happybase; print('ok')"
```
If it fails → use the HBase-shell variant (`*.hb` script, no Python needed).

## 6. Screenshots + submission
- Windows: `Win+Shift+S` (snip) → paste into Paint → save PNG. Linux uni PC: `PrtSc` / `gnome-screenshot -a`.
- Required screens: NiFi canvas (whole flow, all processors started/green, queue counters), `hdfs dfs -ls -R` output, content of a file (`hdfs dfs -cat ... | head`), HBase shell scan.
- Folder → `NAZWISKO_IMIE_NRINDEKSU.zip` → Teams / LeON.
```bash
cd ~ && zip -r NAZWISKO_IMIE_NRINDEKSU.zip exam/
```
