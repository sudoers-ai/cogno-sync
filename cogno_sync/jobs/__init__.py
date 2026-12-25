"""Reminders and repeating tasks: what is due, who sends it, and how it ends.

* :mod:`cogno_sync.jobs.reminders` holds the row (:class:`~cogno_sync.jobs.reminders.Reminder`), its
  states, the wall clock its hours are written in, the store port and an in-memory store.
* :mod:`cogno_sync.jobs.senders` holds the sender port and three senders over parts you inject:
  e-mail, one channel, or the channel each person is on; plus one that only rehearses.
* :mod:`cogno_sync.jobs.worker` is the pass that claims what is due, sends it and settles it.
* :mod:`cogno_sync.jobs.recurring` holds the closed rule of a repeating task ("every Monday at
  08:00"), its next occurrence on a wall clock, and the record of the task.

**Delivery is AT LEAST ONCE.** A message leaves and then the row is settled: two steps, two systems.
What this package does is make the second message rare, and say when it can happen:
:class:`~cogno_sync.jobs.worker.ReminderWorker` lists the cases it closes and the five it cannot.

**A row belongs to one tenant.** The tenant is a required argument wherever a caller names a row, a
row never changes tenant, and a channel that answers for another tenant is refused.

Durable stores, the words a person reads, and the numbers (attempts, intervals, how long a send may
take) are yours. Import the modules by their own names.
"""
