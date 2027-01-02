#!/usr/bin/env python
#   This file is part of nexdatas - Tango Server for NeXus data writer
#
#    Copyright (C) 2026 DESY, Jan Kotanski <jkotan@mail.desy.de>
#
#    nexdatas is free software: you can redistribute it and/or modify
#    it under the terms of the GNU General Public License as published by
#    the Free Software Foundation, either version 3 of the License, or
#    (at your option) any later version.
#
#    nexdatas is distributed in the hope that it will be useful,
#    but WITHOUT ANY WARRANTY; without even the implied warranty of
#    MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
#    GNU General Public License for more details.
#
#    You should have received a copy of the GNU General Public License
#    along with nexdatas.  If not, see <http://www.gnu.org/licenses/>.
#

""" writes the file structure described by blissdata h5maps

An h5map is the JSON description of an HDF5 tree published in the
``h5maps`` key of the scan info, i.e. ``{file path: root group}``.
It is used by :class:`nxsblisswriter.NXSFile.NXSFile` when the scan
has no XML configuration of NXSDataWriter.

The h5maps are read as plain JSON, so the module does not require
``blissdata.h5map`` (blissdata >= 3).  Static groups, datasets,
attributes, soft links, external links and virtual datasets are written
directly.  Datasets with a ``stream`` value are collected by
:attr:`H5MapWriter.streams` and filled with the scan points by
the NXSFile.
"""

import base64
import json
import os

import numpy as np
from pninexus import h5cpp


#: (:obj:`set` <:obj:`str`>) hdf5 item types of h5maps
H5TYPES = {
    "group",
    "dataset",
    "external_binary_dataset",
    "soft_link",
    "external_link",
    "virtual_dataset",
}


def item_type(item):
    """ provides the hdf5 item type of an h5map item

    A dataset can be described only by its value, so every item
    which is not of a known hdf5 type is a dataset.

    :param item: h5map item
    :type item: :obj:`any`
    :returns: hdf5 item type
    :rtype: :obj:`str`
    """
    if isinstance(item, dict):
        itype = item.get("type")
        if itype in H5TYPES:
            return itype
    return "dataset"


def dataset_value(item):
    """ provides the data item of an h5map dataset

    :param item: h5map dataset
    :type item: :obj:`any`
    :returns: data item
    :rtype: :obj:`any`
    """
    if isinstance(item, dict) and item.get("type") == "dataset":
        return item.get("value")
    return item


def attributes(item):
    """ provides attributes of an h5map item

    :param item: h5map item
    :type item: :obj:`any`
    :returns: ``{name: data item}``
    :rtype: :obj:`dict` <:obj:`str`, :obj:`any`>
    """
    if isinstance(item, dict) and item.get("type") in H5TYPES:
        return item.get("attributes") or {}
    return {}


def stream_name(value):
    """ provides the stream name of a stream data item

    :param value: data item
    :type value: :obj:`any`
    :returns: stream name or None
    :rtype: :obj:`str`
    """
    if isinstance(value, dict) and value.get("type") == "stream":
        return value.get("stream")
    return None


def decode(value):
    """ decodes an h5map data item

    :param value: data item, i.e. a JSON value or an ``inline``,
        ``inline_b64`` dictionary
    :type value: :obj:`any`
    :returns: decoded value
    :rtype: :class:`numpy.ndarray`
    """
    if isinstance(value, dict):
        vtype = value.get("type")
        if vtype == "inline":
            return np.array(value["value"], dtype=value["dtype"])
        if vtype == "inline_b64":
            array = np.frombuffer(
                base64.b64decode(value["value"]), dtype=value["dtype"])
            shape = value.get("shape")
            if shape is not None:
                array = array.reshape(shape)
            return array
        if vtype == "stream":
            raise TypeError(
                "stream %s is a reference without value" % value.get("stream"))
        raise ValueError("unsupported data item type: %s" % vtype)
    array = np.asarray(value)
    if array.dtype.kind == "f":
        array = array.astype(np.float64)
    elif array.dtype.kind in "iu":
        array = array.astype(np.int64)
    return array


def pth_name(dtype):
    """ provides the nxsblisswriter type name of a numpy dtype

    :param dtype: numpy dtype
    :type dtype: :class:`numpy.dtype` or :obj:`str`
    :returns: type name, a key of :data:`nxsblisswriter.NXSFile.PTH`
    :rtype: :obj:`str`
    """
    dtype = np.dtype(dtype)
    if dtype.kind in "USO":
        return "str"
    if dtype.kind == "b":
        return "bool"
    if dtype.kind in "iu":
        return dtype.name
    if dtype.kind == "f":
        return "float32" if dtype.itemsize <= 4 else "float64"
    raise ValueError("unsupported dtype: %s" % dtype)


def h5_value(array):
    """ converts a decoded value to a value written by h5cpp

    :param array: decoded value
    :type array: :class:`numpy.ndarray`
    :returns: value
    :rtype: :obj:`any`
    """
    if array.dtype.kind == "S":
        array = np.char.decode(array, "utf-8")
    elif array.dtype.kind == "O":
        array = array.astype(str)
    if not array.shape:
        return array.item()
    return array


def item_paths(item, path="", paths=None):
    """ provides all paths of an h5map tree

    Attributes are described as ``path@name``.

    :param item: h5map item
    :type item: :obj:`any`
    :param path: item path
    :type path: :obj:`str`
    :param paths: collected paths
    :type paths: :obj:`set` <:obj:`str`>
    :returns: paths of items and attributes
    :rtype: :obj:`set` <:obj:`str`>
    """
    if paths is None:
        paths = set()
    paths.add(path or "/")
    for name in attributes(item):
        paths.add("%s@%s" % (path or "/", name))
    if item_type(item) == "group":
        for name, child in (item.get("children") or {}).items():
            item_paths(child, "%s/%s" % (path, name), paths)
    return paths


def find_item(item, path):
    """ provides the h5map item of a path

    :param item: root group of the h5map
    :type item: :obj:`any`
    :param path: item path, e.g. ``/entry/instrument/det01``
    :type path: :obj:`str`
    :returns: h5map item or None
    :rtype: :obj:`any`
    """
    for name in [nd for nd in (path or "").split("/") if nd]:
        if item_type(item) != "group":
            return None
        item = (item.get("children") or {}).get(name)
        if item is None:
            return None
    return item


def select_h5map(h5maps, filenames):
    """ provides the h5map of one of the files

    :param h5maps: ``{file path: h5map}``
    :type h5maps: :obj:`dict` <:obj:`str`, :obj:`any`>
    :param filenames: file names of the written file
    :type filenames: :obj:`list` <:obj:`str`>
    :returns: h5map or None
    :rtype: :obj:`dict` <:obj:`str`, :obj:`any`>
    """
    if not isinstance(h5maps, dict) or not h5maps:
        return None
    names = [str(fn) for fn in filenames if fn]
    for name in names:
        if name in h5maps:
            return h5maps[name]
    absnames = set(os.path.abspath(name) for name in names)
    for key, h5map in h5maps.items():
        if os.path.abspath(str(key)) in absnames:
            return h5map
    return None


class H5MapWriter(object):
    """ writes h5maps into a nexus file
    """

    def __init__(self, nxsfile, h5map):
        """ constructor

        :param nxsfile: nexus file object providing ``write_attr``,
            ``create_vds`` and ``_streams``
        :type nxsfile: :class:`nxsblisswriter.NXSFile.NXSFile`
        :param h5map: root group of the h5map
        :type h5map: :obj:`dict` <:obj:`str`, :obj:`any`>
        """
        #: (:class:`nxsblisswriter.NXSFile.NXSFile`) nexus file object
        self.__nxsfile = nxsfile
        #: (:class:`StreamSet` or :class:`tango.LatestDeviceImpl`) logs
        self._streams = nxsfile._streams
        #: (:obj:`dict` <:obj:`str`, :obj:`any`>) written h5map
        self.h5map = None
        #: (:obj:`list` <(:obj:`str`, :obj:`str`, :obj:`dict`)>)
        #:     stream datasets, i.e. (path, stream name, attributes)
        self.streams = []
        #: (:obj:`set` <:obj:`str`>) paths of items and attributes
        self.paths = set()
        #: (:obj:`set` <:obj:`str`>) paths of stream datasets written by
        #:     others, e.g. by the writers of blissdata plugins after the
        #:     scan, skipped by updates
        self.skip_paths = set()
        #: (:obj:`dict` <:obj:`str`, :obj:`any`>) new h5map
        self.__new = h5map

    def write(self, root):
        """ writes the h5map

        :param root: nexus root group
        :type root: :class:`pninexus.h5cpp.node.Group`
        """
        h5map = self.__new
        if item_type(h5map) != "group":
            raise ValueError("h5map root is not a group")
        self.write_attributes(root, h5map)
        for name, child in (h5map.get("children") or {}).items():
            self.write_item(root, name, child, "/%s" % name)
        self.h5map = h5map
        self.paths = item_paths(h5map)

    def update(self, root, h5map):
        """ updates the file with a new version of the h5map

        Items, which are new or changed, are written.  Items removed
        from the h5map are kept, as well as stream datasets added
        after the scan start.

        :param root: nexus root group
        :type root: :class:`pninexus.h5cpp.node.Group`
        :param h5map: root group of the new h5map
        :type h5map: :obj:`dict` <:obj:`str`, :obj:`any`>
        """
        if item_type(h5map) != "group":
            raise ValueError("h5map root is not a group")
        self.update_group(root, self.h5map or {}, h5map, "")
        self.h5map = h5map
        self.paths = item_paths(h5map)

    def update_group(self, group, old, new, path):
        """ updates an existing group

        :param group: hdf5 group
        :type group: :class:`pninexus.h5cpp.node.Group`
        :param old: previous h5map group
        :type old: :obj:`dict` <:obj:`str`, :obj:`any`>
        :param new: new h5map group
        :type new: :obj:`dict` <:obj:`str`, :obj:`any`>
        :param path: group path
        :type path: :obj:`str`
        """
        if attributes(old) != attributes(new):
            self.write_attributes(group, new)
        ochildren = (old.get("children") or {}) \
            if item_type(old) == "group" else {}
        for name, child in (new.get("children") or {}).items():
            cpath = "%s/%s" % (path, name)
            if cpath in self.skip_paths:
                continue
            ochild = ochildren.get(name)
            exists = group.links.exists(name)
            if exists and _same(ochild, child):
                continue
            ctype = item_type(child)
            try:
                if exists and ctype == "group" and \
                        item_type(ochild) == "group" and \
                        group.has_group(name):
                    self.update_group(
                        group.get_group(name), ochild, child, cpath)
                elif ctype == "dataset" and \
                        stream_name(dataset_value(child)) is not None:
                    if not exists:
                        self._streams.warn(
                            "H5MapWriter::update() - stream dataset "
                            "%s added after the scan start is skipped"
                            % cpath)
                else:
                    if exists:
                        h5cpp.node.remove(base=group, path=h5cpp.Path(name))
                    self.write_item(group, name, child, cpath)
            except Exception as e:
                self._streams.error(
                    "H5MapWriter::update() - %s: %s" % (cpath, str(e)))

    def write_item(self, parent, name, item, path):
        """ writes an h5map item

        :param parent: hdf5 parent group
        :type parent: :class:`pninexus.h5cpp.node.Group`
        :param name: item name
        :type name: :obj:`str`
        :param item: h5map item
        :type item: :obj:`any`
        :param path: item path
        :type path: :obj:`str`
        """
        itype = item_type(item)
        try:
            if itype == "group":
                self.write_group(parent, name, item, path)
            elif itype == "dataset":
                self.write_dataset(parent, name, item, path)
            elif itype == "soft_link":
                self.replace(parent, name)
                h5cpp.node.link(
                    target=h5cpp.Path(item["target_path"]),
                    link_base=parent,
                    link_path=h5cpp.Path(name))
            elif itype == "external_link":
                self.replace(parent, name)
                h5cpp.node.link(
                    target_file=item["target_file"],
                    target=h5cpp.Path(item["target_path"]),
                    link_base=parent,
                    link_path=h5cpp.Path(name))
            elif itype == "virtual_dataset":
                self.write_vds(parent, name, item)
            else:
                self._streams.warn(
                    "H5MapWriter::write_item() - %s of type %s "
                    "is not supported" % (path, itype))
        except Exception as e:
            self._streams.error(
                "H5MapWriter::write_item() - %s: %s" % (path, str(e)))

    def replace(self, parent, name):
        """ removes an existing link from the parent group

        :param parent: hdf5 parent group
        :type parent: :class:`pninexus.h5cpp.node.Group`
        :param name: link name
        :type name: :obj:`str`
        """
        if parent.links.exists(name):
            h5cpp.node.remove(base=parent, path=h5cpp.Path(name))

    def write_group(self, parent, name, item, path):
        """ writes an h5map group

        :param parent: hdf5 parent group
        :type parent: :class:`pninexus.h5cpp.node.Group`
        :param name: group name
        :type name: :obj:`str`
        :param item: h5map group
        :type item: :obj:`dict` <:obj:`str`, :obj:`any`>
        :param path: group path
        :type path: :obj:`str`
        """
        if parent.has_group(name):
            group = parent.get_group(name)
        else:
            self.replace(parent, name)
            group = h5cpp.node.Group(parent, name)
        self.write_attributes(group, item)
        for cname, child in (item.get("children") or {}).items():
            self.write_item(group, cname, child, "%s/%s" % (path, cname))

    def write_dataset(self, parent, name, item, path):
        """ writes an h5map dataset

        Stream datasets are only collected in :attr:`streams`.

        :param parent: hdf5 parent group
        :type parent: :class:`pninexus.h5cpp.node.Group`
        :param name: dataset name
        :type name: :obj:`str`
        :param item: h5map dataset
        :type item: :obj:`any`
        :param path: dataset path
        :type path: :obj:`str`
        """
        value = dataset_value(item)
        stream = stream_name(value)
        if stream is not None:
            self.streams.append((path, stream, attributes(item)))
            return
        array = decode(value)
        dtype = pth_name(array.dtype)
        self.replace(parent, name)
        if array.shape:
            dataspace = h5cpp.dataspace.Simple(tuple(array.shape))
        else:
            dataspace = h5cpp.dataspace.Scalar()
        from .NXSFile import PTH
        dataset = h5cpp.node.Dataset(
            parent, h5cpp.Path(name), PTH[dtype], dataspace)
        dataset.write(h5_value(array))
        self.write_attributes(dataset, item)

    def write_vds(self, parent, name, item):
        """ writes an h5map virtual dataset

        :param parent: hdf5 parent group
        :type parent: :class:`pninexus.h5cpp.node.Group`
        :param name: dataset name
        :type name: :obj:`str`
        :param item: h5map virtual dataset
        :type item: :obj:`dict` <:obj:`str`, :obj:`any`>
        """
        shape = list(item["shape"])
        vmaps = []
        for source in item.get("virtual_sources") or []:
            vspace = source["vspace"]
            sspace = source["src_space"]
            vmaps.append({
                "filename": source["src_file"],
                "path": source["src_dataset"],
                "view": {
                    "dataspace": {"shape": shape},
                    "selection": _selection(vspace),
                },
                "sourceview": {
                    "dataspace": {"shape": _extent(sspace)},
                    "selection": _selection(sspace),
                },
            })
        self.replace(parent, name)
        dataset = self.__nxsfile.create_vds(
            parent, name, pth_name(item["dtype"]), shape, vmaps)
        self.write_attributes(dataset, item)

    def write_attributes(self, node, item):
        """ writes attributes of an h5map item

        :param node: hdf5 group or dataset
        :type node: :class:`pninexus.h5cpp.node.Node`
        :param item: h5map item
        :type item: :obj:`any`
        """
        if node is None:
            return
        am = node.attributes
        for name, value in attributes(item).items():
            try:
                array = decode(value)
                self.__nxsfile.write_attr(
                    am, name, pth_name(array.dtype), h5_value(array))
            except Exception as e:
                self._streams.error(
                    "H5MapWriter::write_attributes() - %s: %s"
                    % (name, str(e)))


def _same(old, new):
    """ compares two h5map items

    :param old: previous item
    :type old: :obj:`any`
    :param new: new item
    :type new: :obj:`any`
    :returns: if the items are equal
    :rtype: :obj:`bool`
    """
    if old is None:
        return False
    try:
        return json.dumps(old, sort_keys=True) == \
            json.dumps(new, sort_keys=True)
    except Exception:
        return False


def _selection(space):
    """ converts an h5map space selection to hyperslab parameters

    :param space: space selection
    :type space: :obj:`dict` <:obj:`str`, :obj:`list` <:obj:`int`>>
    :returns: hyperslab parameters
    :rtype: :obj:`dict` <:obj:`str`, :obj:`tuple` <:obj:`int`>>
    """
    rank = len(space["start"])
    return {
        "offset": tuple(space["start"]),
        "block": tuple(space.get("block") or [1] * rank),
        "count": tuple(space["count"]),
        "stride": tuple(space.get("stride") or [1] * rank),
    }


def _extent(space):
    """ provides the minimal shape containing a space selection

    :param space: space selection
    :type space: :obj:`dict` <:obj:`str`, :obj:`list` <:obj:`int`>>
    :returns: shape
    :rtype: :obj:`list` <:obj:`int`>
    """
    sel = _selection(space)
    return [
        off + (cnt - 1) * std + blk if cnt else off
        for off, blk, cnt, std in zip(
            sel["offset"], sel["block"], sel["count"], sel["stride"])
    ]
