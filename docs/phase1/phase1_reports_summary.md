# Phase-1 Reports Digest & Phase-2 Exact Template Requirements

This file summarizes all Phase-1 reports/presentations (`e:\FYP\PPT&REPORTS\Phase-1\`) and the exact structure of the Phase-2 LaTeX templates (`e:\FYP\PPT&REPORTS\Phase-2\Review-1-LaTeX-Template\`) so Claude Code can understand them immediately without re-parsing large PDFs.

---

## 1. Chronological Phase-1 Progression (`PPT&REPORTS/Phase-1/`)

1. **`Reviews/00_Abstract.docx` & `01_Zeroth_Review_PPT.pdf`:**
   - Defined core problem: Spark Structured Streaming handles crash recovery, not Byzantine workers.
   - Initial scope: Kafka + PySpark Docker cluster (3–5 executors), 4 attack types, selective re-execution, SHA-256 verification, EMA trust scoring, adaptive scheduling/replication without modifying Spark core.

2. **`Reviews/02_First_Review_PPT.pdf` & `02_First_Review_Report.pdf`:**
   - Formalized 5 modules and Algorithms 1–5 (Detection, Multi-Verifier Consensus, Beta-Bernoulli / EMA Trust, Adaptive Verification/Replication, Trust-Aware Priority Scheduling).
   - **Important Panel Review Query (recorded on Slide 2 of Second Review PPT):**
     > *"Use priority-based scheduling from control theory for the nodes to address complexity."*
     - Action planned: Integrate dynamic feedback-control priority scoring using trust $T_e$, load $L_e$, latency drift $D_e$, and fairness $F_e$ into Module 5.

3. **`Reviews/03_Second_Review_PPT.pdf` & `03_Second_Review_Report.pdf`:**
   - Reported Phase-1 implementation completed: `producer/`, `attacks/` (4 attack modes unit-tested), `streaming/` (window aggregation, `ResultSink`, checkpointing), `ground_truth/` (`±0.01` tolerance), `experiments/` (9 experiments in SQLite), `analysis/` (7 Matplotlib plots), `dashboard/index.html`, and 15/15 passing tests.
   - Marked **Module 3 (Multi-Verifier)**, **Module 4 (Trust Registry)**, and **Module 5 (Trust-Aware Adaptive Scheduler)** as **Planned / In Progress for Phase II**.

4. **`Phase1_Final_Report.pdf` (64 pages) & `Phase1_Poster.pptx`:**
   - **Empirical Results Reported (Table 4.1, 9 runs, 10,000 synthetic IoT records, 5 sensors):**
     - Baseline (0% attack): `0/10,000` attacked, `5/5` correct, `4.3 ms` avg latency, `70,464 rec/s`, `TASK SUCCESS`.
     - Value Corruption 5%: `502/10,000` attacked, `0/5` correct (**Byzantine Amplification Effect**), `5.9 ms`, `64,200 rec/s`, `TASK SUCCESS`.
     - Value Corruption 10%: `1,021/10,000`, `0/5` correct, `6.0 ms`, `63,500 rec/s`, `TASK SUCCESS`.
     - Value Corruption 20%: `2,031/10,000`, `0/5` correct, `6.4 ms`, `61,800 rec/s`, `TASK SUCCESS`.
     - Value Corruption 30%: `3,014/10,000`, `0/5` correct, `8.3 ms`, `52,100 rec/s`, `TASK SUCCESS`.
     - Value Corruption 50%: `5,012/10,000`, `0/5` correct, `9.2 ms`, `48,600 rec/s`, `TASK SUCCESS`.
     - Wrong Aggregation 20%: `2,031/10,000`, `0/5` correct, `7.4 ms`, `56,300 rec/s`, `TASK SUCCESS`.
     - Drop Computation 20%: `2,031/10,000`, `0/5` correct, `5.4 ms`, `68,100 rec/s`, `TASK SUCCESS`.
     - Delay Attack 20%: `2,031/10,000`, `5/5` correct, `105.6 ms` ($24.5\times$ inflation), `16,800 rec/s` ($4.19\times$ drop), `TASK SUCCESS`.
   - **Chapter 6 Future Work (Phase II goals):**
     1. Spark Driver Query Listener (`StreamingQueryListener`) / async verification hooks.
     2. Thread-safe Trust State Store (EMA + Beta-Bernoulli scores across batches).
     3. Trust-Aware Adaptive Task Scheduler integration.
     4. Multi-Verifier Quorum Consensus ($k \in \{2, 3\}$) for suspect/quarantined nodes.

---

## 2. Exact Phase-2 Review I Templates (`PPT&REPORTS/Phase-2/Review-1-LaTeX-Template/`)

When generating Phase-2 Review I deliverables, **MUST use these exact LaTeX templates** (keep `ssnreview.cls`, `ssn-logo.png`, Beamer `Madrid` theme, `UniversityBlue`/`AccentBlue` colors, margins, and required chapter/slide structure):

### A. Presentation Template (`Presentation/P2R1_Presentation_Template.tex`)
- Documentclass: `\documentclass[aspectratio=169,11pt]{beamer}`, `\usetheme{Madrid}`, custom footer (`\insertshorttitle` | `Department of Computer Science and Engineering` | `\insertframenumber/\inserttotalframenumber`).
- Required Slides / Sections:
  1. Title Slide (Title, `Phase 2 - Review I`, 3 team members + Reg Nos, Dr. Y. V. Lokeswari, SSN CSE, 2026–2027)
  2. Problem Statement (`alertblock`)
  3. Project Objectives (numbered 1–5)
  4. Proposed System Architecture (diagram highlighting **Phase 1 vs. Phase 2 modules**)
  5. Modules (list all modules, highlight Phase 1, **elaborate Phase 2 modules**)
  6. Core Algorithm / Processing Logic (pseudocode/equations/flow)
  7. Implementation Status (`tabularx`: Module | Status | Evidence / Remarks)
  8. Prototype / Implementation Screenshots (2-column figure layout)
  9. Results and Performance Analysis (chart/table + Key Findings block)
  10. Project Timeline (`tabularx` M1–M6 colored schedule)
  11. Team Responsibilities (member-wise breakdown + status)
  12. References (`thebibliography` IEEE style)
  13. Thank You Slide

### B. Report Template (`Report/p2r1_reviewreport.tex` using `ssnreview.cls`)
- Documentclass: `\documentclass{ssnreview}` (`12pt, a4paper`, `1.5` spacing, `ssn-logo.png` cover page, `\makereviewtitle`, `\reviewfrontmatter`).
- Metadata macros: `\projecttitle`, `\reviewnumber{PHASE 2 - REVIEW REPORT -- I}`, `\students`, `\supervisor`, `\department`, `\institution`, `\academicyear{2026--2027}`.
- Required Chapters:
  - **Chapter 1:** Problem Statement + `\section{Objectives}`
  - **Chapter 2:** Literature Survey (with comparative summary table including Guardian, LAPUTA, SafeSpark, PVDM, SparkLedger, etc.)
  - **Chapter 3:** Methodology (`\section{Architectural Design for Proposed System}` clearly differentiating Phase 1 completed vs. Phase 2 planned/completed; `\section{Modules}` elaborating Phase 2 modules)
  - **Chapter 4:** Implementation (each Phase-2 Review 1 implemented module's purpose, design, and functionality)
  - **Chapter 5:** Results and Discussion (proposed system results vs. baselines + research discussion)
  - **References:** `\begin{thebibliography}{99} ... \end{thebibliography}`
