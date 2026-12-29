package collector

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/shirou/gopsutil/v4/disk"
)

// collectDisks reads one entry per mounted filesystem.
//
// The disk threshold rule is evaluated per filesystem with the mount path as
// its target (plan 0.4.6), so every mount is its own Disk entry carrying a Path
// that does not move between reports.
//
// tmpfs is collected like any other filesystem and left out of alert
// evaluation by the backend (plan 0.4.4). A memory-backed mount has no
// meaningful "disk full" threshold, but an operator can still watch it fill,
// and filtering it here would put a policy decision in the agent — the place
// plan 0.2.2 keeps threshold judgement out of, because a host that scored its
// own metrics could silence its own alerts.
//
// Two partition reads are combined, and the reason is a filesystem type rather
// than a preference. gopsutil's all=false keeps only the filesystems
// /proc/filesystems lists as backed by a block device and drops everything the
// kernel marks "nodev" — which drops tmpfs, and also drops overlay, the root
// filesystem of a container host. So the physical set comes from all=false and
// the nodev filesystems that matter are added from all=true: every tmpfs mount
// and an overlay only at "/" (see nodevFilesystems). squashfs, proc, sysfs and
// the rest stay out: a read-only image mount is always 100% full and would
// trip a disk threshold on every host that has one.
//
// A mount whose usage cannot be read is skipped rather than zeroed, because a
// zeroed filesystem would look like an empty disk and read as healthy. A
// mounted-but-unreadable filesystem — permission denied, unmounted between the
// two calls, or a hung network mount bounded by the caller's ctx — is a normal
// condition on a real host, so it costs only its own entry and the family is
// still complete for every mount that answered. Only when every mount failed
// does the family return an error, so Collect records the section as degraded
// instead of reporting an empty list as the truth about the host.
func (c *Collector) collectDisks(
	ctx context.Context,
	partitions func(context.Context, bool) ([]disk.PartitionStat, error),
	usage func(context.Context, string) (*disk.UsageStat, error),
) ([]Disk, error) {
	physical, err := partitions(ctx, false)
	if err != nil {
		return nil, fmt.Errorf("collect disks: %w", err)
	}
	selected := slices.Clone(physical)
	// The all=true read is additive: failing it costs the nodev filesystems and
	// nothing else, so it is not an error for the family.
	if all, err := partitions(ctx, true); err == nil {
		selected = append(selected, nodevFilesystems(all, physical)...)
	}

	// out starts non-nil so a host with no partitions serialises "disk": []
	// rather than null, and a mount is asked for usage at most once even where
	// both reads listed it.
	out := make([]Disk, 0, len(selected))
	seen := make(map[string]struct{}, len(selected))
	var (
		firstErr   error
		firstMount string
		failed     int
	)
	for _, part := range selected {
		if part.Mountpoint == "" {
			continue
		}
		if _, duplicate := seen[part.Mountpoint]; duplicate {
			continue
		}
		seen[part.Mountpoint] = struct{}{}

		stat, err := usage(ctx, part.Mountpoint)
		if err == nil && stat == nil {
			err = errors.New("usage returned no stat")
		}
		if err != nil {
			failed++
			if firstErr == nil {
				firstErr = err
				firstMount = part.Mountpoint
			}
			continue
		}

		path := stat.Path
		if path == "" {
			path = part.Mountpoint
		}
		fstype := stat.Fstype
		if fstype == "" {
			fstype = part.Fstype
		}
		out = append(out, Disk{
			Device: part.Device,
			Path:   path,
			Fstype: fstype,
			// The backend's DiskMetrics bounds used_percent to [0, 100] and
			// rejects NaN and infinities, and one rejected value fails the
			// whole report (backend/app/schemas/agent.py). clampPercent maps a
			// non-finite or out-of-range reading to the nearest safe value.
			UsedPercent: clampPercent(stat.UsedPercent),
			UsedBytes:   stat.Used,
			FreeBytes:   stat.Free,
			TotalBytes:  stat.Total,
			// A filesystem with no inode table — FAT, some network mounts —
			// reports 0, and the backend reads 0 as "not applicable" rather
			// than "exhausted". It is not an error: the byte counters are still
			// a true reading of the mount.
			InodesFree: stat.InodesFree,
		})
	}
	if len(out) == 0 && failed > 0 {
		// Every mount that was found failed. Returning the empty list would
		// state that the host has no filesystems, so the family reports the
		// first error, wrapped for errors.Is, and the count says how much was
		// lost.
		return nil, fmt.Errorf("collect disks: all %d filesystems failed, first %q: %w", failed, firstMount, firstErr)
	}

	// Sorted by mount path, then device: two snapshots of an unchanged host are
	// byte-comparable, a filesystem's alert instance keeps one stable target
	// between reports (plan 0.4.6), and the ceiling below always drops the late
	// paths rather than an arbitrary subset.
	slices.SortFunc(out, func(a, b Disk) int {
		if order := cmp.Compare(a.Path, b.Path); order != 0 {
			return order
		}
		return cmp.Compare(a.Device, b.Device)
	})
	if len(out) > maxReportFilesystems {
		out = out[:maxReportFilesystems]
	}
	return out, nil
}

// nodevFilesystems picks the nodev mounts plan 0.4.4 stores out of the all=true
// partition list, skipping any mount point the physical read already reported:
// every tmpfs mount, and an overlay only when it is the host's own root.
//
// An overlay at "/" is included because that is a container host's root
// filesystem, and without it such a host would report no disk at all. The
// overlay mounts under /var/lib/docker/overlay2/<id>/merged are left out on
// purpose: each is a second view of the same underlying filesystem, and a host
// running fifty containers would publish fifty duplicate disk series and fifty
// per-mount alert targets (plan 0.4.6 matches on mount path) for one full
// disk. They add no fact an operator does not already read at the underlying
// mount. tmpfs mounts are kept whole because each is an independent
// filesystem; the backend excludes them from alerting, so they cannot multiply
// alerts. The other nodev filesystems stay out for the reason collectDisks
// gives: they are read-only or not storage at all, and reporting them would
// fire disk thresholds at noise.
func nodevFilesystems(all, physical []disk.PartitionStat) []disk.PartitionStat {
	known := make(map[string]struct{}, len(physical))
	for _, part := range physical {
		known[part.Mountpoint] = struct{}{}
	}
	out := make([]disk.PartitionStat, 0, len(all))
	for _, part := range all {
		isTmpfs := part.Fstype == "tmpfs"
		isRootOverlay := part.Fstype == "overlay" && part.Mountpoint == "/"
		if !isTmpfs && !isRootOverlay {
			continue
		}
		if _, duplicate := known[part.Mountpoint]; duplicate {
			continue
		}
		out = append(out, part)
	}
	return out
}
