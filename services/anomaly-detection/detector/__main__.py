import argparse
import json
import logging
from .model import train
from .training_data import generate

def main():
    parser = argparse.ArgumentParser()
    commands = parser.add_subparsers(dest="command", required=True)
    gen = commands.add_parser("generate-normal")
    gen.add_argument("--output", required=True)
    gen.add_argument("--window-seconds", type=int, default=10)
    fit = commands.add_parser("train")
    fit.add_argument("--dataset", required=True)
    fit.add_argument("--output", required=True)
    fit.add_argument("--window-seconds", type=int, default=10)
    commands.add_parser("run")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    if args.command == "generate-normal":
        if not 1 <= args.window_seconds <= 300: parser.error("window seconds must be 1..300")
        print(json.dumps(generate(args.output, args.window_seconds), indent=2))
    elif args.command == "train":
        print(json.dumps(train(args.dataset, args.output, args.window_seconds), indent=2))
    else:
        from .runtime import run
        run()
if __name__ == "__main__": main()
