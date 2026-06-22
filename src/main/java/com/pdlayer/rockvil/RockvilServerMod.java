package com.pdlayer.rockvil;

import net.fabricmc.api.DedicatedServerModInitializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class RockvilServerMod implements DedicatedServerModInitializer {
    private static final Logger LOGGER = LoggerFactory.getLogger("Rockvil");

    @Override
    public void onInitializeServer() {
        RockvilNative.load();
        LOGGER.info("Rockvil dedicated server storage initialized");
    }
}
