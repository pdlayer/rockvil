package com.pdlayer.rockvil.storage;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import net.minecraft.nbt.CompoundTag;
import net.minecraft.nbt.NbtAccounter;
import net.minecraft.nbt.NbtIo;
import net.minecraft.nbt.StreamTagVisitor;

public final class RockvilNbtCodec {
    private RockvilNbtCodec() {
    }

    public static byte[] encode(CompoundTag tag) throws IOException {
        ByteArrayOutputStream raw = new ByteArrayOutputStream();
        try (DataOutputStream output = new DataOutputStream(raw)) {
            NbtIo.write(tag, output);
        }
        return raw.toByteArray();
    }

    public static CompoundTag decode(byte[] value) throws IOException {
        try (ByteArrayInputStream raw = new ByteArrayInputStream(value); DataInputStream input = new DataInputStream(raw)) {
            return NbtIo.read(input, NbtAccounter.unlimitedHeap());
        }
    }

    public static void parse(byte[] value, StreamTagVisitor visitor) throws IOException {
        try (ByteArrayInputStream raw = new ByteArrayInputStream(value); DataInputStream input = new DataInputStream(raw)) {
            NbtIo.parse(input, visitor, NbtAccounter.unlimitedHeap());
        }
    }
}
