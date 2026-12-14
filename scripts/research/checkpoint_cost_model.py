# M1-11b threshold model, see docs/research/2026-12-15-checkpoint-cost.md. Run: python3 -I scripts/research/checkpoint_cost_model.py
# C(S) = k * image GiB, image ~= 1.1 * store; w = 60 MiB/s sustained synced 1 MiB Puts (measured 52-85).
w = 60.0
for name, k in (("M2", 3.7), ("runner", 9.5)):
    for store in (1, 4, 16, 64):
        c = k * 1.1 * store
        row = []
        for t in (128, 256, 448):
            fill = t / w
            row.append("T%d: every %.0fs, %.0f%% applying, %.1f MiB/s, read %.0fx" % (t, fill + c, 100 * fill / (fill + c), t / (fill + c), 5 * 1.1 * store * 1024 / t))
        print(name, "%2d GiB C=%.0fs |" % (store, c), " | ".join(row))
for store in (1, 4, 16, 64, 256):
    t = 0.05 * store * 1024
    print("5%% proportional %3d GiB: T=%.0f MiB, restart up to %.0f MiB (R default 1024)" % (store, t, 2.2 * t))
for f in (1, 4, 16, 64, 256):
    print("f_max for R=1 GiB at %d GiB: %.2f%%" % (f, 100 * (1024 / 2.2) / (f * 1024)))
