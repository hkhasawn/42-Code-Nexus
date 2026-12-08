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


if __name__ == "__main__":
    print("=== Code Nexus - Data Processor ===")

    numeric = NumericProcessor()
    text = TextProcessor()
    log = LogProcessor()

    print("\nTesting Numeric Processor...")
    print(f"Trying to validate input '42': {numeric.validate(42)}")

    print(
        "Trying to validate input 'Hello': "
        f"{numeric.validate('Hello')}"
    )

    print(
        "Test invalid ingestion of string "
        "'foo' without prior validation:"
    )

    try:
        numeric.ingest("foo")  # type: ignore[arg-type]

    except ValueError as error:
        print(f"Got exception: {error}")

    print("Processing data: [1, 2, 3, 4, 5]")

    numeric.ingest([1, 2, 3, 4, 5])

    print("Extracting 3 values...")

    for _ in range(3):
        rank, value = numeric.output()
        print(f"Numeric value {rank}: {value}")

    print("\nTesting Text Processor...")
    print(f"Trying to validate input '42': {text.validate(42)}")

    print("Processing data: ['Hello', 'Nexus', 'World']")

    text.ingest(["Hello", "Nexus", "World"])

    print("Extracting 1 value...")

    rank, value = text.output()

    print(f"Text value {rank}: {value}")

    print("\nTesting Log Processor...")

    print(
        "Trying to validate input 'Hello': "
        f"{log.validate('Hello')}"
    )

    logs: list[dict[str, str]] = [
        {
            "log_level": "NOTICE",
            "log_message": "Connection to server",
        },
        {
            "log_level": "ERROR",
            "log_message": "Unauthorized access!!",
        },
    ]

    print(f"Processing data: {logs}")

    log.ingest(logs)

    print("Extracting 2 values...")

    for _ in range(2):
        rank, value = log.output()
        print(f"Log entry {rank}: {value}")
