package com.pdlayer.rockvil.mixin;

import net.minecraft.server.MinecraftServer;
import org.spongepowered.asm.mixin.Mixin;
import org.spongepowered.asm.mixin.injection.At;
import org.spongepowered.asm.mixin.injection.ModifyArg;

@Mixin(MinecraftServer.class)
public abstract class MinecraftServerMixin {
    @ModifyArg(
        method = "saveAllChunks",
        at = @At(
            value = "INVOKE",
            target = "Lorg/slf4j/Logger;info(Ljava/lang/String;Ljava/lang/Object;)V",
            ordinal = 0,
            remap = false
        ),
        index = 0
    )
    private String rockvil$renamePerDimensionSaveLog(String message) {
        return "RockvilChunkStorage ({}): All chunks are saved";
    }

    @ModifyArg(
        method = "saveAllChunks",
        at = @At(
            value = "INVOKE",
            target = "Lorg/slf4j/Logger;info(Ljava/lang/String;)V",
            ordinal = 0,
            remap = false
        ),
        index = 0
    )
    private String rockvil$renameAllDimensionsSaveLog(String message) {
        return "RockvilChunkStorage: All dimensions are saved";
    }
}
