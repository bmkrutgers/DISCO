# Keep the existing top-level module build and sch_disco.ko output path.
obj-m += sch_disco.o
sch_disco-y := experiments/components/sender/kernel/sch_disco.o

KDIR ?= /lib/modules/$(shell uname -r)/build

.PHONY: all clean
all:
	$(MAKE) -C $(KDIR) M=$(CURDIR) modules

clean:
	$(MAKE) -C $(KDIR) M=$(CURDIR) clean
