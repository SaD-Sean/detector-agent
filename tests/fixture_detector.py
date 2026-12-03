"""A deliberately non-pointwise algorithm for the transport boundary tests."""


class Detector:
    def prepare(self, context, inputs):
        self.rows = []

    def process(self, samples):
        self.rows.extend(samples)
        if len(self.rows) == 1:
            return []
        return [{"type": "alarm", "channel": "algorithm-channel", "start_s": 1, "end_s": 2},
                {"type": "metrics", "throughput": 123, "custom": {"config_version": "private"}}]

    def finish(self, final_seq):
        return [{"type": "summary", "final_seq": final_seq, "samples": self.rows}]

    def close(self):
        pass
