package com.fulan.core.base.config;

import java.io.BufferedReader;
import java.io.InputStreamReader;

/**
 * @Author: JiangDexiang
 * @Date: 2020/8/30 10:47
 * @Description:
 * @Version: 1.0
 */
public abstract class ReadFileContents {

    public static String readJsonFromFile(String fileStr,Class clazz) {
        StringBuilder sb = new StringBuilder();
        try (BufferedReader reader = getBufferedReader(fileStr,clazz)) {
            char[] buffer = new char[1024];
            int len = 0;
            while ((len = reader.read(buffer)) > 0) {
                sb.append(new String(buffer, 0, len));
            }
        } catch (Exception e) {
        }
        return sb.toString();
    }

    private static BufferedReader getBufferedReader(String fileStr,Class clazz) {
        return new BufferedReader(new InputStreamReader(clazz.getClassLoader()
                .getResourceAsStream(fileStr)));
    }
}
