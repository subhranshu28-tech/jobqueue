# jobqueue

Durable Node/SQLite job queue with worker pool, retries, backoff, dead letters, and CLI

## About

# jobqueue

A durable background job queue built with the Node standard library. SQLite stores jobs and attempt history, an HTTP API exposes queue state, and a worker pool retries failures with deterministic exponential backoff. No external packages, no broker, no Docker.

## Problem

Background wor

## Features

- Practical, runnable application or tool
- Well-structured and documented code
- Includes tests where applicable
- Real-world problem solving approach

## Tech Stack

Compatible with full-stack web, AI/data workflows, mobile apps, or systems/CLI tools.

## Quickstart

```bash
cd jobqueue
# Follow project-specific setup and running instructions
```

## License

MIT

---

<div align="center">

<a href="https://github.com/subhranshu28-tech/jobqueue">
  <img src="https://img.shields.io/badge/%E2%AD%90%20Star-jobqueue-22d3ee?style=for-the-badge&logo=nodedotjs&logoColor=black" alt="Star jobqueue"/>
</a>

</div>

<p align="center">
  <sub>⚡ Built as part of a portfolio of real-world projects across Full-Stack, AI/Data, Mobile, and Systems</sub>
</p>

## 🚀 How to Run

### Start the Application
npm start  # runs on port 3200, API at /api/jobs

### Seed/Initialize Data
npm run simulate -- 50  # prefill 50 jobs with history

### Run Tests
npm test  # runs unit tests for job queue logic