# Maatram 360 · MH26-05

A synthetic student-journey prototype for the Maatram HackForge challenge. It connects application, selection, student, career, and append-only change history in one local web app.

## Apply this final UI pass

From your Windows PowerShell, run the bundled `apply-final-pass.ps1`. It backs up existing `main.py`, `README.md`, and the logic test before copying the updated versions into `C:\Users\vinod\Documents\MaatramStudentPlatform`.

## Start

```powershell
cd C:\Users\vinod\Documents\MaatramStudentPlatform
docker compose up --build -d
docker compose ps
docker compose exec api python -m unittest discover -s tests -v
```

Open `http://localhost:8000`. The interface is responsive and uses a black, ivory, and warm-gold palette with a readable serif display face and system body fonts.

## Demo story

The first boot creates an illustrative synthetic activity sequence for the current cycle:

- 10th: Arun Kumar starts and submits an application.
- 12th: Arun withdraws; the record is archived as `WITHDRAWN`, never physically deleted. Kavya Raman and Nila Selvam submit; Hari Prasad saves a draft.
- 13th: Hari edits the draft. The before/after values and reason are retained in the event history.
- 14th: Nila is shortlisted.

The month is selected to keep those dates in the past when the demo starts. These are synthetic examples using reserved `example.test` emails.

## Demo flow

1. **Impact Home**: scroll through cycle pulse, the dated activity story, pathway steps, and challenge scale.
2. **First Step**: save or resume a draft with the same email, upload a PDF/JPG/PNG, then submit while the cycle is open.
3. **Selection Studio**: filter by cycle/status; correct an application with a reason; shortlist, select, reject, or withdraw in bulk with a reason. Selection creates the linked student.
4. **Career Bridge**: search Acme and add a source-tagged career update. Legal suffix normalization is predictable; current profiles derive from dated history.
5. **Change Ledger**: replay all, from a date, or from the bookmark. Replaying twice should not create duplicate notification previews.

## Scope

- Events and their corresponding database changes are committed together. Per-consumer receipts, an outbox, and bookmarks make replay idempotent and allow late lower-ID events to be found.
- Uploads use five-minute S3-compatible signed POSTs. The API checks size, extension, declared MIME, stored MIME, and file signature. The local storage provider and endpoints are configuration-based.
- This is a local prototype with synthetic data, no login/roles, and no real email. Do not enter real student details or documents.
