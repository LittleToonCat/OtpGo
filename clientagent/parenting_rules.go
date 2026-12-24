package clientagent

import (
	"math"
	"slices"
	"strconv"
	"strings"

	"otpgo/dc"
	. "otpgo/util"
)

type parentingRule struct {
	kind, value string
}

type cartesianRule struct {
	start, size, radius uint64
}

func parseCartesianRule(kind, value string) cartesianRule {
	parts := strings.Split(value, ":")
	if (kind != "Cartesian" && kind != "CartesianStated") || len(parts) != 3 {
		return cartesianRule{}
	}
	start, startErr := strconv.ParseUint(parts[0], 10, 32)
	size, sizeErr := strconv.ParseUint(parts[1], 10, 32)
	radius, radiusErr := strconv.ParseUint(parts[2], 10, 32)
	if startErr != nil || sizeErr != nil || radiusErr != nil || size == 0 ||
		size*size > uint64(math.MaxUint32)+1-start || radius > 15 {
		return cartesianRule{}
	}
	return cartesianRule{start, size, radius}
}

func (r cartesianRule) zones(zone Zone_t) []Zone_t {
	if uint64(zone) < r.start || uint64(zone)-r.start >= r.size*r.size {
		return nil
	}
	offset := uint64(zone) - r.start
	row, col := int64(offset/r.size), int64(offset%r.size)
	radius, last := int64(r.radius), int64(r.size)-1
	var zones []Zone_t
	for y := max(0, row-radius); y <= min(row+radius, last); y++ {
		for x := max(0, col-radius); x <= min(col+radius, last); x++ {
			zones = append(zones, Zone_t(r.start+uint64(y)*r.size+uint64(x)))
		}
	}
	return zones
}

func readDefaultParentingRule(class *dc.DCClass) (string, string) {
	field := class.GetFieldByName("setParentingRules")
	if field == nil {
		return "", ""
	}
	dg := NewDatagram()
	dg.AddData(field.GetDefaultValue())
	if dg.Len() < 4 {
		return "", ""
	}
	dgi := NewDatagramIterator(&dg)
	return dgi.ReadString(), dgi.ReadString()
}

func readSentParentingRule(class *dc.DCClass, dgi *DatagramIterator) (string, string) {
	kind, value := dgi.ReadString(), dgi.ReadString()
	if kind == "" {
		return readDefaultParentingRule(class)
	}
	return kind, value
}

func readParentingRule(class *dc.DCClass, dgi *DatagramIterator) (string, string) {
	rule := class.GetFieldByName("setParentingRules")
	if rule == nil {
		return "", ""
	}
	for i := 0; i < class.GetNumInheritedFields(); i++ {
		field := class.GetInheritedField(i)
		if !field.IsRequired() || field.AsMolecularField() != nil {
			continue
		}
		if !field.IsBroadcast() && !field.IsClrecv() {
			continue
		}
		if field.GetNumber() == rule.GetNumber() {
			return readSentParentingRule(class, dgi)
		}
		if !dgi.SkipDCField(field) {
			return "", ""
		}
	}
	if dgi.RemainingSize() == 0 {
		return readDefaultParentingRule(class)
	}
	for count := dgi.ReadUint16(); count > 0; count-- {
		field := class.GetFieldByIndex(int(dgi.ReadUint16()))
		if field == nil {
			break
		}
		if field.GetNumber() == rule.GetNumber() {
			return readSentParentingRule(class, dgi)
		}
		if !dgi.SkipDCField(field) {
			break
		}
	}
	return readDefaultParentingRule(class)
}

func (c *Client) readEntranceParentingRule(class *dc.DCClass, dgi *DatagramIterator) parentingRule {
	offset := dgi.Tell()
	kind, value := readParentingRule(class, dgi)
	dgi.Seek(offset)
	return parentingRule{kind, value}
}

func (c *Client) trackParentingRule(do Doid_t, field dc.DCField, dgi *DatagramIterator) {
	if field.GetName() != "setParentingRules" {
		return
	}
	if obj, ok := c.visibleObjects.Get(do); ok {
		offset := dgi.Tell()
		kind, value := readSentParentingRule(obj.dc, dgi)
		obj.parentingRule = parentingRule{kind, value}
		dgi.Seek(offset)
		c.visibleObjects.Set(do, obj, false)
	}
}

func (c *Client) expandInterest(i *Interest) {
	if i.auto || i.server || len(i.zones) != 1 {
		return
	}
	if obj, ok := c.visibleObjects.Get(i.parent); ok {
		rule := parseCartesianRule(obj.parentingRule.kind, obj.parentingRule.value)
		if zones := rule.zones(i.zones[0]); len(zones) != 0 {
			i.zones = zones
		}
	}
}

func readAutoInterest(class *dc.DCClass) []Zone_t {
	var zones []Zone_t
	if field := class.GetFieldByName("AutoInterest"); field != nil {
		dg := NewDatagram()
		dg.AddData(field.GetDefaultValue())
		dgi := NewDatagramIterator(&dg)
		if dgi.RemainingSize() >= 2 {
			for count := min(int(dgi.ReadUint16()), int(dgi.RemainingSize())) / 4; count > 0; count-- {
				zones = append(zones, dgi.ReadZone())
			}
		}
	}
	for i := 0; i < class.GetNumParents(); i++ {
		for _, zone := range readAutoInterest(class.GetParent(i)) {
			if !slices.Contains(zones, zone) {
				zones = append(zones, zone)
			}
		}
	}
	return zones
}

func (c *Client) nextAutoInterest() uint16 {
	for id := uint16(0xffff); id >= 0xf000; id-- {
		if _, exists := c.interests.Get(id); !exists {
			return id
		}
	}
	return 0
}

func (c *Client) openAutoInterest(do Doid_t, class *dc.DCClass) {
	zones := readAutoInterest(class)
	obj, ok := c.visibleObjects.Get(do)
	if len(zones) == 0 || !ok || obj.autoInterest != 0 {
		return
	}
	id := c.nextAutoInterest()
	if id == 0 {
		c.log.Warnf("No interest left for the auto interest of object %d", do)
		return
	}
	obj.autoInterest = id
	c.visibleObjects.Set(do, obj, false)
	c.addInterest(Interest{id: id, parent: do, zones: zones, server: true, auto: true}, 0, INVALID_CHANNEL)
}

func (c *Client) closeAutoInterest(do Doid_t) {
	obj, ok := c.visibleObjects.Get(do)
	if !ok || obj.autoInterest == 0 {
		return
	}
	id := obj.autoInterest
	obj.autoInterest = 0
	c.visibleObjects.Set(do, obj, false)
	if i, ok := c.interests.Get(id); ok {
		c.removeInterest(i, 0)
	}
}
