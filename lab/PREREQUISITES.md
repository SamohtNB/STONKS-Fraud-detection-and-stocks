# Prerequisites - Kafka & Spark in production (EFREI Bac+5)

Do the **technical setup before session 1**. The first start downloads about 4-5 GB, which is too slow on classroom Wi-Fi.

## 1. What you should already know
| Topic | Minimum level | Self-test |
|---|---|---|
| Python | Variables, functions, imports, reading a stack trace | Can you write a function that filters a list of dicts? |
| SQL | SELECT, WHERE, GROUP BY, JOIN | Can you write revenue per category with GROUP BY? |
| Kafka | Topic, partition, key, consumer group, offset | Can you explain why the same key goes to the same partition? |
| Spark | DataFrame API, transformations vs actions, Structured Streaming basics | Can you explain what `readStream` and `writeStream` do? |
| Command line | Navigate folders, run commands | Can you `cd` into a folder and run a command? |
| Docker | What an image and a container are | Optional: we explain the rest in class |

Gaps are fine. The first 20 minutes of session 1 are a diagnostic quiz and a recap of Kafka and Spark. Revise the Kafka and Spark rows of your previous course notes beforehand.

## 2. Your laptop
| | Minimum | Recommended |
|---|---|---|
| RAM | 8 GB (close other apps, give Docker 6 GB) | 16 GB |
| Free disk | 10 GB | 20 GB |
| CPU | 64-bit, virtualization enabled in BIOS/UEFI | 4+ cores |
| OS | Windows 10/11 64-bit, macOS, or Linux | Windows 11 with WSL 2 |
| Rights | Able to install software | |
| Browser | Chrome, Edge or Firefox | |

No cloud account is needed. Everything runs locally.

If your laptop does not meet this, tell the teacher **before** the class: you will team up with a classmate or use a shared machine.

## 3. Install and prepare (30-45 min, once)
1. **Install Docker Desktop**: https://www.docker.com/products/docker-desktop/
   - Windows: enable WSL 2 when asked (installer does it), then restart if prompted.
   - Docker Desktop is free for education and personal use. On a company laptop, check your licence.
2. **Give Docker enough memory** (Windows with WSL 2): create `%UserProfile%\.wslconfig` with
   ```
   [wsl2]
   memory=6GB
   ```
   then run `wsl --shutdown` and start Docker Desktop again. On macOS: Docker Desktop, Settings, Resources, Memory 6 GB.
3. **Get the lab files** from the teacher (zip or Git) and open a terminal in the `lab` folder.
4. **Check your machine**:
   - Windows: `powershell -ExecutionPolicy Bypass -File tools\check_prereqs.ps1`
   - macOS / Linux: `bash tools/check_prereqs.sh`
5. **Download and start the stack** (needs internet, takes 5-15 minutes the first time):
   ```
   docker compose up -d --build
   docker compose ps
   ```
   Every service should be `running` or `healthy` (`kafka-init` shows `exited (0)`, which is normal).
6. **Open Jupyter**: http://localhost:8888/lab?token=efrei and open `work/lab1_student.ipynb`.
   If you open http://localhost:8888/lab without the token, you get a login page: type `efrei` in the "Password or token" field.
7. **Stop to save battery** until class: `docker compose stop`. Restart with `docker compose up -d`.

## 4. Free ports
5432 (Postgres), 8888 (Jupyter), 4040 (Spark UI), 29092 (Kafka), 3000 (Grafana), 6379 (Redis), 8000 (lab 5 API). If one is taken by another program, close it, or tell the teacher.

## 5. Bring to class
- Laptop, charger, and the lab folder already built (step 5 done).
- Your team (3-4 people). One laptop in the team must run the stack.

## 6. Common setup problems
| Problem | Fix |
|---|---|
| "Docker Desktop requires virtualization" | Enable Intel VT-x / AMD-V in BIOS/UEFI |
| `docker` not found in the terminal | Restart the terminal (or the PC) after installation |
| WSL error on Windows | Run `wsl --update` in PowerShell, then restart Docker Desktop |
| Build hangs or is slow | Check internet access, retry `docker compose up -d --build` |
| Containers stop with exit code 137 | Not enough memory: raise Docker memory (step 2) |
| Port already allocated | Another program uses it: close it |
