# fault-tolerant-event-ticket-booking

A fault-tolerant distributed event ticket booking system developed for the
SCS2314 Middleware Architecture group assignment.

## Team

| Name                 | Index Number | Email                          | Role                      |
|----------------------|--------------|--------------------------------|---------------------------|
| T.L. Atapattu            | 24000213     | thenugi19@gmail.com            | Time & ordering           |
| W.K.Y. Rasanjana               | 24001724     | yasirurasanjana37@gmail.com    | Consensus                 |
| H.D.R. Kumarasinghe  | 24001104     | dinethkumarasinghe03@gmail.com | Replication & consistency |
| G.C. Radeesa         | 24001678     | cradeesa@gmail.com             | Fault tolerance           |

## How to run

### Prerequisites

- Python 3.12
- Git

### 1. Clone the repository

```powershell
git clone https://github.com/Thenu1219/fault-tolerant-event-ticket-booking.git
cd fault-tolerant-event-ticket-booking
```

### 2. Create and activate a virtual environment

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\Activate.ps1
```

### 3. Install dependencies

```powershell
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
python -m pip check
```

### 4. Run the application

```powershell
python -m uvicorn src.main:app --host 127.0.0.1 --port 8000
```

- Health endpoint: http://127.0.0.1:8000/health
- Swagger API documentation: http://127.0.0.1:8000/docs

Expected health response:

```json
{"status": "ok"}
```

The health endpoint indicates application process liveness only.

### 5. Run automated tests

Stop the server using Ctrl+C and execute:

```powershell
python -m pytest -v
```
