The lastplayed stream declaration retries with backoff until JetStream accepts it, instead of giving up after one failed attempt and dropping every position update until the next restart.
