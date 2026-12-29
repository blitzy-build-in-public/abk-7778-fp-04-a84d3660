package collector

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/shirou/gopsutil/v4/disk"

	"github.com/fleetview/fleetview/agent/internal/config"
)

// diskPartitions is the partitions seam collectDisks takes, standing in for
// gopsutil's disk.PartitionsWithContext. The two reads are kept apart because
// they answer different questions: all=false is the set of filesystems the
// kernel backs with a block device, all=true is every mount including the nodev
// ones. asked records each all= value in the order it was requested, which is
// how a test proves both reads happen on the success path and that the additive
// one is never attempted after the physical read has failed.
type diskPartitions struct {
	physical    []disk.PartitionStat
	all         []disk.PartitionStat
	physicalErr error
	allErr      error
	asked       []bool
}

func (p *diskPartitions) partitions(_ context.Context, all bool) ([]disk.PartitionStat, error) {
	p.asked = append(p.asked, all)
	if all {
		if p.allErr != nil {
			return nil, p.allErr
		}
		return p.all, nil
	}
	if p.physicalErr != nil {
		return nil, p.physicalErr
	}
	return p.physical, nil
}

// diskUsage is the usage seam: a mountpoint answers with the stat the map
// holds, a mountpoint in fail answers with that error, and a mountpoint in
// neither answers with an error of its own. An unscripted mount is therefore
// the unreadable mount these tests stand in for, so a filesystem the collector
// was never meant to reach fails loudly instead of answering zeros that would
// read as an empty disk. asked counts the queries per mountpoint, which is how a
// test proves a repeated mountpoint costs one statfs and a mount that was not
// selected costs none — no real mount is ever read and no test depends on the
// filesystems of the machine it runs on.
type diskUsage struct {
	stats map[string]*disk.UsageStat
	fail  map[string]error
	asked map[string]int
}

func (u *diskUsage) usage(_ context.Context, mountpoint string) (*disk.UsageStat, error) {
	if u.asked == nil {
		u.asked = make(map[string]int)
	}
	u.asked[mountpoint]++
	if err, scripted := u.fail[mountpoint]; scripted {
		return nil, err
	}
	stat, scripted := u.stats[mountpoint]
	if !scripted {
		return nil, fmt.Errorf("diskUsage: mountpoint %q was never scripted", mountpoint)
	}
	return stat, nil
}

// newPartition builds a partition literal. Device, mountpoint and filesystem
// type are the only fields collectDisks reads, and naming them positionally
// keeps a table of mounts readable as the host it describes.
func newPartition(device, mountpoint, fstype string) disk.PartitionStat {
	return disk.PartitionStat{Device: device, Mountpoint: mountpoint, Fstype: fstype}
}

// newUsage builds a usage stat for the common case: the stat reports the mount
// point and filesystem type the partition already carried, which is what
// gopsutil answers for a real mount, so a table states only the numbers it is
// about. The fallback cases set the stat's Path and Fstype themselves.
func newUsage(mountpoint, fstype string, usedPercent float64, used, free, total, inodesFree uint64) *disk.UsageStat {
	return &disk.UsageStat{
		Path:        mountpoint,
		Fstype:      fstype,
		UsedPercent: usedPercent,
		Used:        used,
		Free:        free,
		Total:       total,
		InodesFree:  inodesFree,
	}
}

// collectDisksFrom runs the family against the two scripted sources and fails
// the test on an unexpected error. A Collector with no configuration is enough:
// collectDisks reads nothing but its arguments.
func collectDisksFrom(t *testing.T, parts *diskPartitions, usage *diskUsage) []Disk {
	t.Helper()
	got, err := (&Collector{}).collectDisks(context.Background(), parts.partitions, usage.usage)
	if err != nil {
		t.Fatalf("collectDisks() error = %v, want nil", err)
	}
	return got
}

// diskPaths lists a family's mount paths in the order it reports them, so an
// ordering or selection assertion does not repeat the other seven fields.
func diskPaths(disks []Disk) []string {
	out := make([]string, 0, len(disks))
	for _, d := range disks {
		out = append(out, d.Path)
	}
	return out
}

// diskByPath indexes a family by mount path — the target a disk rule evaluates
// (plan 0.4.6), which is the identity of an entry — so a test can look one
// filesystem up without depending on its position.
func diskByPath(disks []Disk) map[string]Disk {
	out := make(map[string]Disk, len(disks))
	for _, d := range disks {
		out[d.Path] = d
	}
	return out
}

// TestCollectDisks pins the eight per-filesystem fields of plan 0.4.2 and the
// tmpfs rule of plan 0.4.4. The family reports what the host's filesystems say:
// every value comes from the mount itself, nothing is scored, and an entry a
// host really has is never dropped for looking uninteresting.
func TestCollectDisks(t *testing.T) {
	cases := []struct {
		name     string
		physical []disk.PartitionStat
		all      []disk.PartitionStat
		stats    map[string]*disk.UsageStat
		want     []Disk
		about    string
	}{
		{
			// The assertion this file exists for. plan 0.4.4 stores tmpfs and
			// leaves it out of alert evaluation in the backend, because a
			// memory-backed mount has no meaningful "disk full" threshold; the
			// alert decision belongs to the backend (plan 0.2.2 keeps threshold
			// judgement out of the agent, since a host that scored its own
			// metrics could silence its own alerts). Filtering tmpfs here would
			// put that policy in the agent and make the time-series store
			// disagree with the backend about what the host has mounted, so a
			// tmpfs filter added to disk.go has to fail this case.
			name:     "tmpfs is retained",
			physical: []disk.PartitionStat{newPartition("/dev/vda1", "/", "ext4")},
			all:      []disk.PartitionStat{newPartition("tmpfs", "/run", "tmpfs")},
			stats: map[string]*disk.UsageStat{
				"/":    newUsage("/", "ext4", 71.8, 26843545600, 10737418240, 40265318400, 1183422),
				"/run": newUsage("/run", "tmpfs", 41.2, 430000000, 600000000, 1030000000, 0),
			},
			want: []Disk{
				{
					Device:      "/dev/vda1",
					Path:        "/",
					Fstype:      "ext4",
					UsedPercent: 71.8,
					UsedBytes:   26843545600,
					FreeBytes:   10737418240,
					TotalBytes:  40265318400,
					InodesFree:  1183422,
				},
				{
					Device:      "tmpfs",
					Path:        "/run",
					Fstype:      "tmpfs",
					UsedPercent: 41.2,
					UsedBytes:   430000000,
					FreeBytes:   600000000,
					TotalBytes:  1030000000,
				},
			},
			about: "the tmpfs mount is in the family; the alert exclusion is the backend's",
		},
		{
			name:     "one ext4 root maps every field",
			physical: []disk.PartitionStat{newPartition("/dev/vda1", "/", "ext4")},
			stats: map[string]*disk.UsageStat{
				"/": {
					Path:        "/",
					Fstype:      "ext4",
					UsedPercent: 71.8,
					Used:        26843545600,
					Free:        10737418240,
					Total:       40265318400,
					InodesTotal: 2621440,
					InodesFree:  1183422,
				},
			},
			want: []Disk{{
				Device:      "/dev/vda1",
				Path:        "/",
				Fstype:      "ext4",
				UsedPercent: 71.8,
				UsedBytes:   26843545600,
				FreeBytes:   10737418240,
				TotalBytes:  40265318400,
				InodesFree:  1183422,
			}},
			about: "device, path, fstype, percent and the four counters, one for one",
		},
		{
			name:     "a filesystem with no inode table is reported, not skipped",
			physical: []disk.PartitionStat{newPartition("/dev/vda15", "/boot/efi", "vfat")},
			stats: map[string]*disk.UsageStat{
				"/boot/efi": {
					Path:        "/boot/efi",
					Fstype:      "vfat",
					UsedPercent: 8.4,
					Used:        1048576,
					Free:        114294784,
					Total:       115343360,
					InodesTotal: 0,
					InodesFree:  0,
				},
			},
			want: []Disk{{
				Device:      "/dev/vda15",
				Path:        "/boot/efi",
				Fstype:      "vfat",
				UsedPercent: 8.4,
				UsedBytes:   1048576,
				FreeBytes:   114294784,
				TotalBytes:  115343360,
				InodesFree:  0,
			}},
			about: "0 inodes means no inode table, which the backend reads as not applicable",
		},
		{
			name:     "path and filesystem type fall back to the partition",
			physical: []disk.PartitionStat{newPartition("/dev/vdb", "/srv", "xfs")},
			stats: map[string]*disk.UsageStat{
				"/srv": {UsedPercent: 12.5, Used: 65536, Free: 458752, Total: 524288},
			},
			want: []Disk{{
				Device:      "/dev/vdb",
				Path:        "/srv",
				Fstype:      "xfs",
				UsedPercent: 12.5,
				UsedBytes:   65536,
				FreeBytes:   458752,
				TotalBytes:  524288,
			}},
			about: "a stat that names no path or type leaves the mount's own values in place",
		},
		{
			name:     "the filesystem type the stat reports wins over the partition's",
			physical: []disk.PartitionStat{newPartition("/dev/vdc", "/mnt/backup", "auto")},
			stats: map[string]*disk.UsageStat{
				"/mnt/backup": newUsage("/mnt/backup", "ext4", 55.0, 0, 0, 0, 0),
			},
			want: []Disk{{
				Device:      "/dev/vdc",
				Path:        "/mnt/backup",
				Fstype:      "ext4",
				UsedPercent: 55.0,
			}},
			about: "the stat read the mounted superblock; the partition table only guessed",
		},
		{
			name:     "percentages are rounded to two decimals",
			physical: []disk.PartitionStat{newPartition("/dev/vda1", "/", "ext4")},
			stats: map[string]*disk.UsageStat{
				"/": newUsage("/", "ext4", 71.836, 0, 0, 0, 0),
			},
			want: []Disk{{
				Device:      "/dev/vda1",
				Path:        "/",
				Fstype:      "ext4",
				UsedPercent: 71.84,
			}},
			about: "the package rounds so two hosts on identical hardware compare equal",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			parts := &diskPartitions{physical: tc.physical, all: tc.all}
			usage := &diskUsage{stats: tc.stats}
			got, err := (&Collector{}).collectDisks(context.Background(), parts.partitions, usage.usage)
			if err != nil {
				t.Fatalf("collectDisks() error = %v, want nil (%s)", err, tc.about)
			}
			if !slices.Equal(got, tc.want) {
				t.Errorf("collectDisks() = %+v, want %+v (%s)", got, tc.want, tc.about)
			}
		})
	}
}

// TestCollectDisksNodevSelection pins the two-read rule of plan 0.4.4.
// gopsutil's all=false keeps only the filesystems the kernel backs with a block
// device and drops everything it marks nodev — which drops tmpfs, and also drops
// overlay, the root filesystem of a container host. So the physical set comes
// from all=false and the nodev filesystems the plan stores are added from
// all=true: every tmpfs mount, and an overlay only when it is the host's own
// root. squashfs, proc and sysfs stay out (a read-only image mount is always
// 100% full and would trip a disk threshold on every host that has one), and the
// per-container overlay mounts under /var/lib/docker/overlay2 stay out because
// each is a second view of one underlying filesystem, so fifty containers would
// publish fifty duplicate series and fifty per-mount alert targets for one full
// disk. A mount that is not selected is never asked for usage, which the unasked
// assertions prove.
func TestCollectDisksNodevSelection(t *testing.T) {
	sentinel := errors.New("read /proc/self/mountinfo: permission denied")
	cases := []struct {
		name          string
		physical      []disk.PartitionStat
		all           []disk.PartitionStat
		allErr        error
		stats         map[string]*disk.UsageStat
		wantPaths     []string
		wantUnasked   []string
		wantAskedOnce []string
		about         string
	}{
		{
			name:     "every tmpfs mount is added",
			physical: []disk.PartitionStat{newPartition("/dev/vda1", "/", "ext4")},
			all: []disk.PartitionStat{
				newPartition("/dev/vda1", "/", "ext4"),
				newPartition("tmpfs", "/run", "tmpfs"),
				newPartition("tmpfs", "/dev/shm", "tmpfs"),
			},
			stats: map[string]*disk.UsageStat{
				"/":        newUsage("/", "ext4", 40, 0, 0, 0, 0),
				"/run":     newUsage("/run", "tmpfs", 12, 0, 0, 0, 0),
				"/dev/shm": newUsage("/dev/shm", "tmpfs", 0, 0, 0, 0, 0),
			},
			wantPaths: []string{"/", "/dev/shm", "/run"},
			about:     "each tmpfs mount is an independent filesystem, not a duplicate view",
		},
		{
			name: "an overlay at the root is added",
			all:  []disk.PartitionStat{newPartition("overlay", "/", "overlay")},
			stats: map[string]*disk.UsageStat{
				"/": newUsage("/", "overlay", 63.4, 0, 0, 0, 0),
			},
			wantPaths: []string{"/"},
			about:     "the root overlay is a container host's only filesystem",
		},
		{
			name:     "an overlay below the root is left out",
			physical: []disk.PartitionStat{newPartition("/dev/vda1", "/", "ext4")},
			all: []disk.PartitionStat{
				newPartition("overlay", "/var/lib/docker/overlay2/9f2c1a/merged", "overlay"),
			},
			stats: map[string]*disk.UsageStat{
				"/": newUsage("/", "ext4", 40, 0, 0, 0, 0),
			},
			wantPaths:   []string{"/"},
			wantUnasked: []string{"/var/lib/docker/overlay2/9f2c1a/merged"},
			about:       "a container's merged view is a second reading of the underlying filesystem",
		},
		{
			name:     "other nodev filesystems are left out",
			physical: []disk.PartitionStat{newPartition("/dev/vda1", "/", "ext4")},
			all: []disk.PartitionStat{
				newPartition("/dev/loop3", "/snap/core/1", "squashfs"),
				newPartition("proc", "/proc", "proc"),
				newPartition("sysfs", "/sys", "sysfs"),
				newPartition("bpf", "/sys/fs/bpf", "bpf"),
			},
			stats: map[string]*disk.UsageStat{
				"/": newUsage("/", "ext4", 40, 0, 0, 0, 0),
			},
			wantPaths:   []string{"/"},
			wantUnasked: []string{"/snap/core/1", "/proc", "/sys", "/sys/fs/bpf"},
			about:       "a read-only image mount is always 100% full and would fire every threshold",
		},
		{
			name:     "a mount the physical read already reported is not added twice",
			physical: []disk.PartitionStat{newPartition("overlay", "/", "overlay")},
			all:      []disk.PartitionStat{newPartition("overlay", "/", "overlay")},
			stats: map[string]*disk.UsageStat{
				"/": newUsage("/", "overlay", 63.4, 0, 0, 0, 0),
			},
			wantPaths:     []string{"/"},
			wantAskedOnce: []string{"/"},
			about:         "one mount, one entry and one statfs however many reads listed it",
		},
		{
			name:     "a failed all=true read costs only the nodev mounts",
			physical: []disk.PartitionStat{newPartition("/dev/vda1", "/", "ext4")},
			allErr:   sentinel,
			stats: map[string]*disk.UsageStat{
				"/": newUsage("/", "ext4", 40, 0, 0, 0, 0),
			},
			wantPaths: []string{"/"},
			about:     "the nodev read is additive, so its failure is not a failure of the family",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			parts := &diskPartitions{physical: tc.physical, all: tc.all, allErr: tc.allErr}
			usage := &diskUsage{stats: tc.stats}
			got, err := (&Collector{}).collectDisks(context.Background(), parts.partitions, usage.usage)
			if err != nil {
				t.Fatalf("collectDisks() error = %v, want nil (%s)", err, tc.about)
			}
			if paths := diskPaths(got); !slices.Equal(paths, tc.wantPaths) {
				t.Errorf("collectDisks() paths = %v, want %v (%s)", paths, tc.wantPaths, tc.about)
			}
			for _, mount := range tc.wantUnasked {
				if n := usage.asked[mount]; n != 0 {
					t.Errorf("usage was asked %d times for %q, want 0: the mount is not selected", n, mount)
				}
			}
			for _, mount := range tc.wantAskedOnce {
				if n := usage.asked[mount]; n != 1 {
					t.Errorf("usage was asked %d times for %q, want 1", n, mount)
				}
			}
		})
	}
}

// TestCollectDisksDeduplicatesMountpoints covers a mountpoint both partition
// reads list, which is the ordinary case for a block-device filesystem: the
// first partition entry describes it, a second entry for the same mountpoint is
// ignored, and the mount is statfs'd once. Two entries for one mountpoint would
// otherwise publish two series and two per-mount alert targets (plan 0.4.6) for
// one filesystem.
func TestCollectDisksDeduplicatesMountpoints(t *testing.T) {
	parts := &diskPartitions{
		physical: []disk.PartitionStat{
			newPartition("/dev/vda1", "/data", "ext4"),
			newPartition("/dev/vdb", "/data", "xfs"),
		},
		all: []disk.PartitionStat{newPartition("/dev/vdc", "/data", "btrfs")},
	}
	usage := &diskUsage{stats: map[string]*disk.UsageStat{
		"/data": newUsage("/data", "ext4", 30, 1024, 7168, 8192, 512),
	}}

	got := collectDisksFrom(t, parts, usage)

	if len(got) != 1 {
		t.Fatalf("collectDisks() = %+v, want exactly one entry for /data", got)
	}
	if got[0].Device != "/dev/vda1" {
		t.Errorf("Device = %q, want %q: the first partition entry describes the mount", got[0].Device, "/dev/vda1")
	}
	if n := usage.asked["/data"]; n != 1 {
		t.Errorf("usage was asked %d times for /data, want 1", n)
	}
}

// TestCollectDisksSkipsPartitionWithoutMountpoint covers the partition row that
// names no mount point — a malformed /proc/self/mountinfo entry, or a device
// with no filesystem on it. There is nothing to statfs and nothing an operator
// could be shown, so the row is dropped without being counted as a failed mount:
// it must not open a disk alert, and it must not make a host with one bad row
// look like a host whose filesystems are all unreadable.
func TestCollectDisksSkipsPartitionWithoutMountpoint(t *testing.T) {
	parts := &diskPartitions{
		physical: []disk.PartitionStat{
			newPartition("/dev/vda1", "", "ext4"),
			newPartition("/dev/vda2", "/srv", "ext4"),
		},
		all: []disk.PartitionStat{newPartition("tmpfs", "", "tmpfs")},
	}
	usage := &diskUsage{stats: map[string]*disk.UsageStat{
		"/srv": newUsage("/srv", "ext4", 22.5, 0, 0, 0, 0),
	}}

	got := collectDisksFrom(t, parts, usage)

	if paths := diskPaths(got); !slices.Equal(paths, []string{"/srv"}) {
		t.Errorf("collectDisks() paths = %v, want [/srv]: a row with no mount point has nothing to report", paths)
	}
	if n := usage.asked[""]; n != 0 {
		t.Errorf("usage was asked %d times for the empty mount point, want 0", n)
	}
}

// TestCollectDisksSkipsOneUnreadableMount pins the rule that a mounted but
// unreadable filesystem is a normal condition rather than a failed family:
// permission denied, a mount unmounted between the partition read and the
// statfs, or a hung network mount bounded by the caller's ctx costs only its own
// entry. A zeroed filesystem would look like an empty disk and read as healthy,
// so the mount is left out instead of being reported as zeros.
func TestCollectDisksSkipsOneUnreadableMount(t *testing.T) {
	physical := []disk.PartitionStat{
		newPartition("/dev/vda1", "/boot", "ext4"),
		newPartition("/dev/vda2", "/var", "ext4"),
		newPartition("/dev/vda3", "/home", "ext4"),
	}
	stats := map[string]*disk.UsageStat{
		"/boot": newUsage("/boot", "ext4", 20, 0, 0, 0, 0),
		"/home": newUsage("/home", "ext4", 35, 0, 0, 0, 0),
	}

	t.Run("the usage read fails", func(t *testing.T) {
		parts := &diskPartitions{physical: physical}
		usage := &diskUsage{
			stats: stats,
			fail:  map[string]error{"/var": errors.New("statfs /var: permission denied")},
		}

		got := collectDisksFrom(t, parts, usage)

		if paths := diskPaths(got); !slices.Equal(paths, []string{"/boot", "/home"}) {
			t.Errorf("collectDisks() paths = %v, want [/boot /home]: the unreadable mount alone is skipped", paths)
		}
		if _, present := diskByPath(got)["/var"]; present {
			t.Error("collectDisks() reported /var, want it absent: a zeroed filesystem reads as an empty disk")
		}
	})

	t.Run("the usage read answers nothing", func(t *testing.T) {
		parts := &diskPartitions{physical: physical}
		usage := &diskUsage{stats: map[string]*disk.UsageStat{
			"/boot": stats["/boot"],
			"/var":  nil,
			"/home": stats["/home"],
		}}

		got := collectDisksFrom(t, parts, usage)

		if paths := diskPaths(got); !slices.Equal(paths, []string{"/boot", "/home"}) {
			t.Errorf("collectDisks() paths = %v, want [/boot /home]: a nil stat is a mount that answered nothing", paths)
		}
	})
}

// TestCollectDisksFailsWhenEveryMountFails pins the one disk failure that is an
// error. Reporting an empty list would state that the host has no filesystems,
// so the family returns the first error wrapped for errors.Is, naming how many
// mounts were lost and which one failed first. Collect then records the section
// as degraded and keeps the empty slice it started with, which is what the
// report serialises as "disk": [] (see TestCollectDisksCarriedByCollect).
func TestCollectDisksFailsWhenEveryMountFails(t *testing.T) {
	first := errors.New("statfs /boot: permission denied")
	parts := &diskPartitions{physical: []disk.PartitionStat{
		newPartition("/dev/vda1", "/boot", "ext4"),
		newPartition("/dev/vda2", "/var", "ext4"),
		newPartition("/dev/vda3", "/home", "ext4"),
	}}
	usage := &diskUsage{fail: map[string]error{
		"/boot": first,
		"/var":  errors.New("statfs /var: input/output error"),
		"/home": errors.New("statfs /home: transport endpoint is not connected"),
	}}

	got, err := (&Collector{}).collectDisks(context.Background(), parts.partitions, usage.usage)

	if err == nil {
		t.Fatalf("collectDisks() error = nil, want the %q failure reported", first)
	}
	if !errors.Is(err, first) {
		t.Errorf("collectDisks() error = %v, want it to wrap the first failure %v", err, first)
	}
	if !strings.HasPrefix(err.Error(), "collect disks:") {
		t.Errorf("collectDisks() error = %q, want it to start with %q", err, "collect disks:")
	}
	if !strings.Contains(err.Error(), "/boot") {
		t.Errorf("collectDisks() error = %q, want it to name the first mount that failed", err)
	}
	if !strings.Contains(err.Error(), "3") {
		t.Errorf("collectDisks() error = %q, want it to say how many filesystems were lost", err)
	}
	if len(got) != 0 {
		t.Errorf("collectDisks() = %+v, want no entries when every mount failed", got)
	}
}

// TestCollectDisksPartitionListFailure covers the partition read itself. Its
// failure is the family's failure — there is no list to enumerate — and the
// additive all=true read is never attempted after it, so a host whose mountinfo
// cannot be read costs one failed call rather than two.
func TestCollectDisksPartitionListFailure(t *testing.T) {
	sentinel := errors.New("read /proc/self/mountinfo: input/output error")
	parts := &diskPartitions{physicalErr: sentinel}
	usage := &diskUsage{}

	got, err := (&Collector{}).collectDisks(context.Background(), parts.partitions, usage.usage)

	if err == nil {
		t.Fatal("collectDisks() error = nil, want the partition read failure")
	}
	if !errors.Is(err, sentinel) {
		t.Errorf("collectDisks() error = %v, want it to wrap %v", err, sentinel)
	}
	if !strings.HasPrefix(err.Error(), "collect disks:") {
		t.Errorf("collectDisks() error = %q, want it to start with %q", err, "collect disks:")
	}
	if len(got) != 0 {
		t.Errorf("collectDisks() = %+v, want no entries when the partition list failed", got)
	}
	if !slices.Equal(parts.asked, []bool{false}) {
		t.Errorf("partition reads asked for all= %v, want [false]: the additive read is dead weight once the physical one failed", parts.asked)
	}
	if len(usage.asked) != 0 {
		t.Errorf("usage was asked for %v, want nothing: no mountpoint was ever named", usage.asked)
	}
}

// TestCollectDisksReadsBothPartitionLists pins the order and the count of the
// two partition reads on the path that succeeds: all=false first, because its
// answer decides whether there is anything to report at all, then all=true for
// the nodev filesystems plan 0.4.4 stores.
func TestCollectDisksReadsBothPartitionLists(t *testing.T) {
	parts := &diskPartitions{
		physical: []disk.PartitionStat{newPartition("/dev/vda1", "/", "ext4")},
		all:      []disk.PartitionStat{newPartition("tmpfs", "/run", "tmpfs")},
	}
	usage := &diskUsage{stats: map[string]*disk.UsageStat{
		"/":    newUsage("/", "ext4", 40, 0, 0, 0, 0),
		"/run": newUsage("/run", "tmpfs", 1, 0, 0, 0, 0),
	}}

	got := collectDisksFrom(t, parts, usage)

	if !slices.Equal(parts.asked, []bool{false, true}) {
		t.Errorf("partition reads asked for all= %v, want [false true]", parts.asked)
	}
	if paths := diskPaths(got); !slices.Equal(paths, []string{"/", "/run"}) {
		t.Errorf("collectDisks() paths = %v, want [/ /run]", paths)
	}
}

// TestCollectDisksOrdersByPathThenDevice pins the ordering rule and the reason
// it exists: a filesystem's alert instance is keyed on the mount path (plan
// 0.4.6), so the path must not move between reports, and two snapshots of an
// unchanged host have to be byte-comparable for a diff to mean anything. Device
// is the tiebreak for the case where two mounts report the same path.
func TestCollectDisksOrdersByPathThenDevice(t *testing.T) {
	t.Run("mountpoints come back sorted by path", func(t *testing.T) {
		parts := &diskPartitions{
			physical: []disk.PartitionStat{
				newPartition("/dev/vda3", "/var", "ext4"),
				newPartition("/dev/vda1", "/", "ext4"),
				newPartition("/dev/vda4", "/home", "ext4"),
			},
			all: []disk.PartitionStat{newPartition("tmpfs", "/run", "tmpfs")},
		}
		usage := &diskUsage{stats: map[string]*disk.UsageStat{
			"/":     newUsage("/", "ext4", 40, 0, 0, 0, 0),
			"/run":  newUsage("/run", "tmpfs", 1, 0, 0, 0, 0),
			"/home": newUsage("/home", "ext4", 55, 0, 0, 0, 0),
			"/var":  newUsage("/var", "ext4", 61, 0, 0, 0, 0),
		}}

		got := collectDisksFrom(t, parts, usage)

		want := []string{"/", "/home", "/run", "/var"}
		if paths := diskPaths(got); !slices.Equal(paths, want) {
			t.Errorf("collectDisks() paths = %v, want %v: the alert target must not move between reports", paths, want)
		}
	})

	t.Run("two mounts reporting one path are ordered by device", func(t *testing.T) {
		parts := &diskPartitions{physical: []disk.PartitionStat{
			newPartition("/dev/vdb", "/mnt/b", "ext4"),
			newPartition("/dev/vda", "/mnt/a", "ext4"),
		}}
		usage := &diskUsage{stats: map[string]*disk.UsageStat{
			"/mnt/a": newUsage("/data", "ext4", 20, 0, 0, 0, 0),
			"/mnt/b": newUsage("/data", "ext4", 30, 0, 0, 0, 0),
		}}

		got := collectDisksFrom(t, parts, usage)

		if len(got) != 2 {
			t.Fatalf("collectDisks() = %+v, want both mounts", got)
		}
		if got[0].Device != "/dev/vda" || got[1].Device != "/dev/vdb" {
			t.Errorf("collectDisks() devices = [%s %s], want [/dev/vda /dev/vdb]", got[0].Device, got[1].Device)
		}
	})

	t.Run("the same host collected twice orders identically", func(t *testing.T) {
		collect := func() []Disk {
			parts := &diskPartitions{
				physical: []disk.PartitionStat{
					newPartition("/dev/vda2", "/var", "ext4"),
					newPartition("/dev/vda1", "/", "ext4"),
					newPartition("/dev/vda3", "/home", "ext4"),
				},
				all: []disk.PartitionStat{
					newPartition("tmpfs", "/run", "tmpfs"),
					newPartition("tmpfs", "/dev/shm", "tmpfs"),
				},
			}
			usage := &diskUsage{stats: map[string]*disk.UsageStat{
				"/":        newUsage("/", "ext4", 40, 0, 0, 0, 0),
				"/run":     newUsage("/run", "tmpfs", 1, 0, 0, 0, 0),
				"/dev/shm": newUsage("/dev/shm", "tmpfs", 2, 0, 0, 0, 0),
				"/home":    newUsage("/home", "ext4", 55, 0, 0, 0, 0),
				"/var":     newUsage("/var", "ext4", 61, 0, 0, 0, 0),
			}}
			return collectDisksFrom(t, parts, usage)
		}

		first := collect()
		second := collect()

		if !slices.Equal(first, second) {
			t.Errorf("two collections of one host differ:\n first = %+v\nsecond = %+v", first, second)
		}
	})
}

// TestCollectDisksCapsAtMaxFilesystems pins the ceiling snapshot.go declares. A
// host with a pathological number of mounts is cut at maxReportFilesystems after
// the sort, so the entries that survive are the early paths — "/" and the mounts
// beside it — and one report's size stays bounded whatever the host looks like.
func TestCollectDisksCapsAtMaxFilesystems(t *testing.T) {
	count := maxReportFilesystems + 6
	physical := make([]disk.PartitionStat, 0, count)
	stats := make(map[string]*disk.UsageStat, count)
	// Generated in descending path order so a family that skipped the sort would
	// keep the wrong end of the list.
	for i := count - 1; i >= 0; i-- {
		path := fmt.Sprintf("/mnt/%03d", i)
		physical = append(physical, newPartition(fmt.Sprintf("/dev/vd%02d", i), path, "ext4"))
		stats[path] = newUsage(path, "ext4", 10, 0, 0, 0, 0)
	}
	parts := &diskPartitions{physical: physical}
	usage := &diskUsage{stats: stats}

	got := collectDisksFrom(t, parts, usage)

	if len(got) != maxReportFilesystems {
		t.Fatalf("collectDisks() = %d entries, want exactly %d", len(got), maxReportFilesystems)
	}
	if got[0].Path != "/mnt/000" {
		t.Errorf("first path = %q, want /mnt/000: the ceiling keeps the early paths", got[0].Path)
	}
	lastKept := fmt.Sprintf("/mnt/%03d", maxReportFilesystems-1)
	if got[len(got)-1].Path != lastKept {
		t.Errorf("last path = %q, want %q", got[len(got)-1].Path, lastKept)
	}
	dropped := fmt.Sprintf("/mnt/%03d", maxReportFilesystems)
	if _, present := diskByPath(got)[dropped]; present {
		t.Errorf("collectDisks() reported %q, want it dropped by the ceiling", dropped)
	}
}

// TestCollectDisksClampsPercentages pins the guard the backend's validator
// needs: DiskMetrics bounds used_percent to [0, 100] with allow_inf_nan=False,
// and one rejected value fails the whole report, so a non-finite or
// out-of-range reading becomes the nearest safe value rather than travelling.
func TestCollectDisksClampsPercentages(t *testing.T) {
	cases := []struct {
		name    string
		reading float64
		want    float64
		about   string
	}{
		{
			name:    "NaN becomes zero",
			reading: math.NaN(),
			want:    0,
			about:   "0/0 on a filesystem with no blocks must not put NaN on the wire",
		},
		{
			name:    "positive infinity becomes zero",
			reading: math.Inf(1),
			want:    0,
			about:   "allow_inf_nan=False rejects infinity as well as NaN",
		},
		{
			name:    "negative infinity becomes zero",
			reading: math.Inf(-1),
			want:    0,
			about:   "a statfs that divided by a zero total",
		},
		{
			name:    "a negative percentage becomes zero",
			reading: -0.5,
			want:    0,
			about:   "used_percent is bounded at ge=0",
		},
		{
			name:    "a percentage above 100 is clamped to 100",
			reading: 100.4,
			want:    100,
			about:   "used_percent is bounded at le=100",
		},
		{
			name:    "a percentage that rounds up is clamped to 100",
			reading: 99.999,
			want:    100,
			about:   "rounding happens before the ceiling",
		},
		{
			name:    "an ordinary percentage is rounded to two decimals",
			reading: 71.836,
			want:    71.84,
			about:   "two decimals so two hosts on identical hardware compare equal",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			parts := &diskPartitions{physical: []disk.PartitionStat{newPartition("/dev/vda1", "/", "ext4")}}
			usage := &diskUsage{stats: map[string]*disk.UsageStat{
				"/": newUsage("/", "ext4", tc.reading, 0, 0, 0, 0),
			}}

			got := collectDisksFrom(t, parts, usage)

			if len(got) != 1 {
				t.Fatalf("collectDisks() = %+v, want the one filesystem", got)
			}
			if got[0].UsedPercent != tc.want {
				t.Errorf("UsedPercent = %v, want %v (%s)", got[0].UsedPercent, tc.want, tc.about)
			}
		})
	}

	// json.Marshal refuses to encode NaN or an infinity at all, so a non-nil
	// error here is a non-finite reading that escaped the clamp; the token scan
	// catches an overt slip as well.
	t.Run("a family of non-finite readings still marshals", func(t *testing.T) {
		readings := map[string]float64{
			"/":     math.NaN(),
			"/boot": math.Inf(1),
			"/var":  math.Inf(-1),
			"/home": -3,
			"/srv":  140,
		}
		physical := make([]disk.PartitionStat, 0, len(readings))
		stats := make(map[string]*disk.UsageStat, len(readings))
		for path, reading := range readings {
			physical = append(physical, newPartition("/dev/vda1", path, "ext4"))
			stats[path] = newUsage(path, "ext4", reading, 0, 0, 0, 0)
		}

		got := collectDisksFrom(t, &diskPartitions{physical: physical}, &diskUsage{stats: stats})

		payload, err := json.Marshal(got)
		if err != nil {
			t.Fatalf("json.Marshal([]Disk) error = %v, want a finite payload", err)
		}
		for _, token := range []string{"NaN", "Inf"} {
			if strings.Contains(string(payload), token) {
				t.Errorf("payload = %s, want no %s token", payload, token)
			}
		}
	})
}

// TestCollectDisksJSONKeys pins the wire contract: the eight keys are exactly
// the DiskMetrics fields of backend/app/schemas/agent.py, so a rename here would
// silently drop the value from every report.
func TestCollectDisksJSONKeys(t *testing.T) {
	payload, err := json.Marshal([]Disk{{
		Device:      "/dev/vda1",
		Path:        "/",
		Fstype:      "ext4",
		UsedPercent: 71.8,
		UsedBytes:   26843545600,
		FreeBytes:   10737418240,
		TotalBytes:  40265318400,
		InodesFree:  1183422,
	}})
	if err != nil {
		t.Fatalf("json.Marshal([]Disk) error = %v", err)
	}

	var decoded []map[string]any
	if err := json.Unmarshal(payload, &decoded); err != nil {
		t.Fatalf("json.Unmarshal(payload) error = %v", err)
	}
	if len(decoded) != 1 {
		t.Fatalf("marshalled %d objects, want 1", len(decoded))
	}

	got := slices.Sorted(maps.Keys(decoded[0]))
	want := []string{
		"device",
		"free_bytes",
		"fstype",
		"inodes_free",
		"path",
		"total_bytes",
		"used_bytes",
		"used_percent",
	}
	if !slices.Equal(got, want) {
		t.Errorf("Disk JSON keys = %v, want exactly %v", got, want)
	}
	if decoded[0]["device"] != "/dev/vda1" || decoded[0]["path"] != "/" || decoded[0]["fstype"] != "ext4" {
		t.Errorf("marshalled entry = %v, want the device, path and fstype it carries", decoded[0])
	}
	if decoded[0]["used_percent"] != 71.8 || decoded[0]["inodes_free"] != float64(1183422) {
		t.Errorf("marshalled entry = %v, want used_percent 71.8 and inodes_free 1183422", decoded[0])
	}
}

// TestCollectDisksEmptyHostMarshalsEmptyArray pins the non-nil slice the family
// starts with: a host with no partitions serialises "disk": [] rather than null,
// so a watcher never has to tell "this host has no filesystems" from "the store
// received nothing".
func TestCollectDisksEmptyHostMarshalsEmptyArray(t *testing.T) {
	parts := &diskPartitions{}
	usage := &diskUsage{}

	got := collectDisksFrom(t, parts, usage)

	if got == nil {
		t.Fatal("collectDisks() = nil, want a non-nil empty slice")
	}
	if len(got) != 0 {
		t.Errorf("collectDisks() = %+v, want no entries", got)
	}
	if len(usage.asked) != 0 {
		t.Errorf("usage was asked for %v, want nothing on a host with no partitions", usage.asked)
	}
	payload, err := json.Marshal(got)
	if err != nil {
		t.Fatalf("json.Marshal([]Disk) error = %v", err)
	}
	if string(payload) != "[]" {
		t.Errorf("marshalled family = %s, want []", payload)
	}
}

// TestCollectDisksCarriedByCollect runs the family the way a report does.
// Collect wires disk to gopsutil directly (disk.PartitionsWithContext and
// disk.UsageWithContext), so there is no seam here to make a partition read
// fail: the failure paths are the ones the family answers on its own
// (TestCollectDisksPartitionListFailure, TestCollectDisksFailsWhenEveryMountFails).
// What this test pins is that the disk family never costs the rest of the
// report — Collect answers no error whatever the family found, keeps the
// non-nil slice it started with for a family that found nothing, and fills in
// every other section regardless.
func TestCollectDisksCarriedByCollect(t *testing.T) {
	cfg := &config.Config{ReportInterval: config.Duration(30 * time.Second)}
	clock := &advancingClock{at: time.Date(2026, 5, 4, 10, 15, 30, 0, time.UTC)}
	c, err := New(cfg, snapshotCounterDeps(Deps{Probe: okProbe, Clock: clock.Now, LookPath: noSystemctl}))
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	// The first collection has no counters to compare against, so the network
	// family emits nothing on it by design (see collectNet): the second report
	// is the one that shows the other families still being measured, against the
	// counters snapshotCounterDeps injects and the clock advance below.
	if _, err := c.Collect(context.Background()); err != nil {
		t.Fatalf("first Collect() error = %v, want nil", err)
	}
	clock.Advance(30 * time.Second)

	snap, err := c.Collect(context.Background())
	if err != nil {
		t.Fatalf("Collect() error = %v, want nil: a degraded section is not a failed report", err)
	}

	if snap.Metrics.Disk == nil {
		t.Fatal("metrics.disk = nil, want the empty slice Collect starts with so the key serialises []")
	}
	if len(snap.Metrics.Disk) == 0 {
		t.Error("metrics.disk is empty, want the host's filesystems: a host always has a root mount")
	}
	if len(snap.Metrics.Disk) > maxReportFilesystems {
		t.Errorf("metrics.disk = %d entries, want at most %d", len(snap.Metrics.Disk), maxReportFilesystems)
	}
	for i, d := range snap.Metrics.Disk {
		if d.Path == "" {
			t.Errorf("metrics.disk[%d] = %+v, want a mount path: it is the alert target", i, d)
		}
		if math.IsNaN(d.UsedPercent) || d.UsedPercent < 0 || d.UsedPercent > 100 {
			t.Errorf("metrics.disk[%d].used_percent = %v, want a value in [0, 100]", i, d.UsedPercent)
		}
		if d.Fstype == "overlay" && d.Path != "/" {
			t.Errorf("metrics.disk[%d] = %+v, want only an overlay at the root reported", i, d)
		}
		if i > 0 {
			prev := snap.Metrics.Disk[i-1]
			if prev.Path > d.Path || (prev.Path == d.Path && prev.Device > d.Device) {
				t.Errorf("metrics.disk is out of order at %d: %q/%q before %q/%q",
					i, prev.Path, prev.Device, d.Path, d.Device)
			}
		}
	}

	if snap.Inventory.Hostname == "" {
		t.Error("inventory.hostname is empty, want the host's name")
	}
	if snap.Metrics.Mem.TotalBytes == 0 {
		t.Error("metrics.mem.total_bytes = 0, want the host's memory")
	}
	if len(snap.Metrics.Net) == 0 {
		t.Error("metrics.net is empty, want at least one interface")
	} else if first := snap.Metrics.Net[0]; first.RecvBPS == nil || *first.RecvBPS != 1024 ||
		first.SentBPS == nil || *first.SentBPS != 512 {
		t.Errorf("metrics.net[0] = %+v, want the 1024/512 bps the injected counter step (30720/15360 bytes) over the injected 30s interval produces", first)
	}
	if snap.IntervalSeconds != 30 {
		t.Errorf("interval_seconds = %d, want 30 from the configuration", snap.IntervalSeconds)
	}
}
