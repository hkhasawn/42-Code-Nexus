from abc import ABC, abstractmethod
from typing import Any, Protocol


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

        elif isinstance(data, list):
            for item in data:
                if (
                    isinstance(item, bool)
                    or not isinstance(item, (int, float))
                ):
                    return False

            return True

        return False

    def ingest(
        self,
        data: int | float | list[int | float]
    ) -> None:
        if not self.validate(data):
            raise Exception("Improper numeric data")

        elif isinstance(data, list):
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

        elif isinstance(data, list):
            for item in data:
                if not isinstance(item, str):
                    return False

            return True

        return False

    def ingest(self, data: str | list[str]) -> None:
        if not self.validate(data):
            raise Exception("Improper text data")

        elif isinstance(data, list):
            for item in data:
                self.store.append((self.rank, item))
                self.rank += 1

        else:
            self.store.append((self.rank, data))
            self.rank += 1


class LogProcessor(DataProcessor):
    def validate(self, data: Any) -> bool:
        if isinstance(data, dict):
            for i, j in data.items():
                if not (
                    isinstance(i, str)
                    and isinstance(j, str)
                ):
                    return False

            return True

        elif isinstance(data, list):
            for i in data:
                if not self.validate(i):
                    return False

            return True

        else:
            return False

    def ingest(
        self,
        data: dict[str, str] | list[dict[str, str]]
    ) -> None:
        if not self.validate(data):
            raise Exception("Improper log data")

        if isinstance(data, dict):
            final_string = (
                f"{data['log_level']}: "
                f"{data['log_message']}"
            )

            self.store.append((self.rank, final_string))
            self.rank += 1

        elif isinstance(data, list):
            for item in data:
                final_string = (
                    f"{item['log_level']}: "
                    f"{item['log_message']}"
                )

                self.store.append((self.rank, final_string))
                self.rank += 1


class ExportPlugin(Protocol):
    def process_output(
        self,
        data: list[tuple[int, str]]
    ) -> None:
        pass


class DataStream:
    def __init__(self) -> None:
        self.store: list[DataProcessor] = []

    def register_processor(self, proc: DataProcessor) -> None:
        self.store.append(proc)

    def process_stream(self, stream: list[Any]) -> None:
        for i in stream:
            temp = False

            for j in self.store:
                if j.validate(i):
                    j.ingest(i)
                    temp = True
                    break

            if not temp:
                print(
                    "DataStream error - "
                    f"Can't process element in stream: {i}"
                )

    def print_processors_stats(self) -> None:
        for proc in self.store:
            print(
                f"{proc.__class__.__name__}: "
                f"total {proc.rank} items processed, "
                f"remaining {len(proc.store)} on processor"
            )

    def output_pipeline(
        self,
        nb: int,
        plugin: ExportPlugin
    ) -> None:
        for proc in self.store:
            temp = []

            for i in range(nb):
                if proc.store:
                    temp += [proc.output()]

            if temp:
                plugin.process_output(temp)


class CSVExportPlugin:
    def process_output(
        self,
        data: list[tuple[int, str]]
    ) -> None:
        lst = []

        for i, j in data:
            lst.append(j)

        res = ",".join(lst)
        print(res)


class JSONExportPlugin:
    def process_output(
        self,
        data: list[tuple[int, str]]
    ) -> None:
        lst: list[str] = []

        for i, j in data:
            lst.append(f'"item_{i}": "{j}"')

        result = f'{{{",".join(lst)}}}'
        print(result)


if __name__ == "__main__":
    print("=== Code Nexus - Data Pipeline ===")

    print("Initialize Data Stream...")
    ds: DataStream = DataStream()
    print("== DataStream statistics ==")
    ds.print_processors_stats()

    print("\nRegistering Processors")
    ds.register_processor(NumericProcessor())
    ds.register_processor(TextProcessor())
    ds.register_processor(LogProcessor())

    batch1: list[Any] = [
        'Hello world',
        [3.14, -1, 2.71],
        [
            {
                'log_level': 'WARNING',
                'log_message': 'Telnet access! Use ssh instead'
            },
            {
                'log_level': 'INFO',
                'log_message': 'User wil is connected'
            }
        ],
        42,
        ['Hi', 'five']
    ]

    print(f"\nSend first batch of data on stream: {batch1}")
    ds.process_stream(batch1)
    print("== DataStream statistics ==")
    ds.print_processors_stats()

    print("\nSend 3 processed data from each processor to a CSV plugin:")
    csv_plugin: CSVExportPlugin = CSVExportPlugin()
    ds.output_pipeline(3, csv_plugin)
    print("== DataStream statistics ==")
    ds.print_processors_stats()

    batch2: list[Any] = [
        21,
        ['I love AI', 'LLMs are wonderful', 'Stay healthy'],
        [
            {
                'log_level': 'ERROR',
                'log_message': '500 server crash'
            },
            {
                'log_level': 'NOTICE',
                'log_message': 'Certificate expires in 10 days'
            }
        ],
        [32, 42, 64, 84, 128, 168],
        'World hello'
    ]

    print(f"\nSend another batch of data: {batch2}")
    ds.process_stream(batch2)
    print("== DataStream statistics ==")
    ds.print_processors_stats()

    print("\nSend 5 processed data from each processor to a JSON")
