package com.cloudchip.os;

import com.google.androidgamesdk.GameActivity;

public class MainActivity extends GameActivity {
    static {
        System.loadLibrary("cloud_chip_os");
    }
}
