from abc import ABC, abstractmethod
from typing import Any


class DataProcessor(ABC):
    def __init__(self) -> None:
        self.store: list[tuple[int, str]] = []
        self.rank = 0

    @abstractmethod
    def validate(self, data: Any) -> bool:
        pass

    @abstractmethod
    def ingest(self, data: Any) -> None:
        pass

    def output(self) -> tuple[int, str]:
        return self.store.pop(0)


class NumericProcessor(DataProcessor):
    def validate(self, data: Any) -> bool:
        if isinstance(data, bool):
            return False

        if isinstance(data, (int, float)):
            return True

        if isinstance(data, list):
            for item in data:
                if isinstance(item, bool):
                    return False

                if not isinstance(item, (int, float)):
                    return False

            return True

        return False

    def ingest(self, data: int | float | list[int | float]) -> None:
        if not self.validate(data):
            raise ValueError("Improper numeric data")

        if isinstance(data, list):
            for item in data:
                self.store.append((self.rank, str(item)))
                self.rank += 1
        else:
            self.store.append((self.rank, str(data)))
            self.rank += 1


class TextProcessor(DataProcessor):
    def validate(self, data: Any) -> bool:
        if isinstance(data, str):
            return True

        if isinstance(data, list):
            for item in data:
                if not isinstance(item, str):
                    return False

            return True

        return False

    def ingest(self, data: str | list[str]) -> None:
        if not self.validate(data):
            raise ValueError("Improper text data")

        if isinstance(data, list):
            for item in data:
                self.store.append((self.rank, item))
                self.rank += 1
        else:
            self.store.append((self.rank, data))
            self.rank += 1


class LogProcessor(DataProcessor):
    def validate(self, data: Any) -> bool:
        if isinstance(data, dict):
            for key, value in data.items():
                if not isinstance(key, str):
                    return False

                if not isinstance(value, str):
                    return False

            return True

        if isinstance(data, list):
            for item in data:
                if not self.validate(item):
                    return False

            return True

        return False

    def ingest(
        self,
        data: dict[str, str] | list[dict[str, str]],
    ) -> None:
        if not self.validate(data):
            raise ValueError("Improper log data")

        if isinstance(data, dict):
            final_string = (
                f"{data['log_level']}: "
                f"{data['log_message']}"
            )

            self.store.append((self.rank, final_string))
            self.rank += 1

        else:
            for item in data:
                final_string = (
                    f"{item['log_level']}: "
                    f"{item['log_message']}"
                )

                self.store.append((self.rank, final_string))
                self.rank += 1


class DataStream:
    def __init__(self) -> None:
        self.store: list[DataProcessor] = []

    def register_processor(self, proc: DataProcessor) -> None:
        self.store.append(proc)

    def process_stream(self, stream: list[Any]) -> None:
        for item in stream:
            processed = False

            for processor in self.store:
                if processor.validate(item):
                    processor.ingest(item)
                    processed = True
                    break

            if not processed:
                print(
                    "DataStream error - "
                    "Can't process element in stream: ..."
                )

    def print_processors_stats(self) -> None:
        for proc in self.store:
            print(
                f"{proc.__class__.__name__}: "
                f"total {proc.rank} items processed, "
                f"remaining {len(proc.store)} on processor"
            )


if __name__ == "__main__":
    print("=== Code Nexus - Data Stream ===")

    stream = DataStream()

    numeric = NumericProcessor()
    text = TextProcessor()
    log = LogProcessor()

    print("\nInitialize Data Stream...")
    print("== DataStream statistics ==")
    stream.print_processors_stats()

    print("\nRegistering Numeric Processor")
    stream.register_processor(numeric)

    batch: list[Any] = [
        "Hello world",
        [3.14, -1, 2.71],
        [
            {
                "log_level": "WARNING",
                "log_message": "Telnet access! Use ssh instead",
            },
            {
                "log_level": "INFO",
                "log_message": "User wil is connected",
            },
        ],
        42,
        ["Hi", "five"],
    ]

    print(f"\nSend first batch of data on stream: {batch}")
    stream.process_stream(batch)

    print("\n== DataStream statistics ==")
    stream.print_processors_stats()

    print("\nRegistering other data processors")
    stream.register_processor(text)
    stream.register_processor(log)

    print("\nSend the same batch again")
    stream.process_stream(batch)

    print("\n== DataStream statistics ==")
    stream.print_processors_stats()

    print(
        "\nConsume some elements from the data processors:"
        " Numeric 3, Text 2, Log 1"
    )

    for _ in range(3):
        print(numeric.output())

    for _ in range(2):
        print(text.output())

    for _ in range(1):
        print(log.output())

    print("\n== DataStream statistics ==")
    stream.print_processors_stats()
