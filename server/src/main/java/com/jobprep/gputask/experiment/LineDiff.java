package com.jobprep.gputask.experiment;

import java.util.ArrayList;
import java.util.List;

/** 逐行比较两段文字，只留下改动的地方和前后各两行。每行写成“行号 +/- 内容”，删掉的行用原来的行号。 */
final class LineDiff {

    private static final int CONTEXT = 2;

    private static final int MAX_CELLS = 9_000_000;

    private LineDiff() {
    }

    static List<String> of(String before, String after) {
        String[] a = before.split("\\R", -1);
        String[] b = after.split("\\R", -1);
        if ((long) a.length * b.length > MAX_CELLS) {
            return List.of("文件太大，不逐行比较");
        }
        // same[i][j]：a 从第 i 行开始、b 从第 j 行开始，最多有多少行能对上（最长公共子序列）
        int[][] same = new int[a.length + 1][b.length + 1];
        for (int i = a.length - 1; i >= 0; i--) {
            for (int j = b.length - 1; j >= 0; j--) {
                same[i][j] = a[i].equals(b[j]) ? same[i + 1][j + 1] + 1 : Math.max(same[i + 1][j], same[i][j + 1]);
            }
        }
        List<String> all = new ArrayList<>();
        List<Integer> changed = new ArrayList<>();
        for (int i = 0, j = 0; i < a.length || j < b.length;) {
            if (i < a.length && j < b.length && a[i].equals(b[j])) {
                all.add((j + 1) + "   " + b[j++]);
                i++;
                continue;
            }
            changed.add(all.size());
            boolean removed = j == b.length || (i < a.length && same[i + 1][j] >= same[i][j + 1]);
            all.add(removed ? (i + 1) + " - " + a[i++] : (j + 1) + " + " + b[j++]);
        }
        List<String> out = new ArrayList<>();
        int next = 0;
        for (int at : changed) {
            int from = Math.max(next, at - CONTEXT);
            if (from > next && !out.isEmpty()) {
                out.add("…");
            }
            next = Math.max(next, Math.min(all.size(), at + CONTEXT + 1));
            out.addAll(all.subList(Math.min(from, next), next));
        }
        return out;
    }
}
