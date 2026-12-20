# Requirements verification
| Required item | Status / evidence |
|---|---|
| Two user types, event management, browsing, booking and role control | Implemented; tests passed in both modes |
| Background booking confirmation | Durable job and real Resend HTTP integration implemented; provider payload contract tested. Actual mailbox delivery **pending** live credentials |
| Background event update notification | Distinct recipient fan-out + persisted jobs implemented/tested; actual mailbox delivery **pending** |
| Stress initial and final | 40 isolated HTTP stress trials complete; raw JSON/console and performance report; no synthetic email sends |
| Show breaking point vs optimization | Baseline and optimized runtime modes retained; reproducible test script and results |
| All design decisions in README | Complete |
| Online deployment | Blueprint prepared; live deployment and PostgreSQL verification **pending** |
| Demo video 2–5 minutes, face, English, screen, deployed calls, three points | Demo script and live API command prepared; **user must record with their own face and voice after deploy/email verification** |
| Google Form submission | Pending video and verified deployment |
