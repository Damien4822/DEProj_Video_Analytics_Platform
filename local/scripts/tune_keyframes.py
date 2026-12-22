"""Show how many keyframes each difference threshold would keep for one video file. Writes nothing to the pipeline.

    python scripts/tune_keyframes.py talk.mp4
    python scripts/tune_keyframes.py talk.mp4 --thresholds 8 16 24 --save-frames /tmp/kf

Vision time grows with the number of keyframes, so this is the cheapest lever. A lower count is not
better by itself: use --save-frames and look at what a threshold keeps before setting DIFF_THRESHOLD.
"""
import argparse
from pathlib import Path

import cv2

from vidpipe.keyframes import iter_keyframes


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("video", type=Path)
    parser.add_argument("--thresholds", type=float, nargs="+", default=[8, 12, 16, 20, 25, 30, 40])
    parser.add_argument("--sample-fps", type=float, default=1.0)
    parser.add_argument("--save-frames", type=Path, metavar="DIR",
                        help="write the kept frames to DIR/<threshold>/<second>.jpg")
    args = parser.parse_args()

    # A threshold below zero keeps every sample: the base for the percentages.
    samples = sum(1 for _ in iter_keyframes(args.video, args.sample_fps, -1))
    print(f"{args.video.name}: {samples} samples at {args.sample_fps:g} per second\n")
    print("threshold  keyframes  kept")
    for threshold in args.thresholds:
        kept = 0
        out = args.save_frames / f"{threshold:g}" if args.save_frames else None
        if out:
            out.mkdir(parents=True, exist_ok=True)
        for start_s, frame in iter_keyframes(args.video, args.sample_fps, threshold):
            kept += 1
            if out:
                cv2.imwrite(str(out / f"{start_s:08.1f}.jpg"), frame)
        print(f"{threshold:9g}  {kept:9d}  {kept / max(samples, 1):4.0%}")


if __name__ == "__main__":
    main()
