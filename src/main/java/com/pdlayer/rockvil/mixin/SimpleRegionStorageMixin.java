package com.pdlayer.rockvil.mixin;

import com.pdlayer.rockvil.storage.RockvilIOWorker;
import java.nio.file.Path;
import net.minecraft.world.level.chunk.storage.IOWorker;
import net.minecraft.world.level.chunk.storage.RegionStorageInfo;
import net.minecraft.world.level.chunk.storage.SimpleRegionStorage;
import org.spongepowered.asm.mixin.Mixin;
import org.spongepowered.asm.mixin.injection.At;
import org.spongepowered.asm.mixin.injection.Redirect;

@Mixin(SimpleRegionStorage.class)
public abstract class SimpleRegionStorageMixin {
    @Redirect(
        method = "<init>",
        at = @At(
            value = "NEW",
            target = "net/minecraft/world/level/chunk/storage/IOWorker"
        )
    )
    private IOWorker rockvil$createWorker(RegionStorageInfo info, Path folder, boolean syncWrites) {
        return RockvilIOWorker.create(info, folder, syncWrites);
    }
}
