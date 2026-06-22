package com.pdlayer.rockvil;

import net.fabricmc.api.ModInitializer;

public final class RockvilMod implements ModInitializer {
    public static final String MOD_ID = "rockvil";

    @Override
    public void onInitialize() {
        RockvilNative.load();
    }
}
