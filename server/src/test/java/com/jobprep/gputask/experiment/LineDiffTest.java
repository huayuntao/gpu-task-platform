package com.jobprep.gputask.experiment;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import org.junit.jupiter.api.Test;

class LineDiffTest {

    @Test
    void showsChangedLinesWithTwoLinesAround() {
        String before = "a\nb\nc\nd\ne\nf\ng\nh\ni\nj";
        String after = "a\nb\nc\nD\ne\nf\ng\nh\ni\nj\nk";
        assertThat(LineDiff.of(before, after)).containsExactly(
                "2   b", "3   c", "4 - d", "4 + D", "5   e", "6   f", "…", "9   i", "10   j", "11 + k");
        assertThat(LineDiff.of(before, before)).isEmpty();
        assertThat(LineDiff.of("a\r\nb", "a\nb")).isEmpty();                    // 只有换行符不同，不算改动
        String big = "x\n".repeat(4000);
        assertThat(LineDiff.of(big, big + "y")).hasSize(1);
    }

    /** 随便改一段文字，按结果里的加减都能还原，而且不会把没改的行说成改了。 */
    @Test
    void everyChangeIsReported() {
        Random r = new Random(1);
        for (int round = 0; round < 300; round++) {
            List<String> a = IntStream.range(0, r.nextInt(12)).mapToObj(i -> "L" + r.nextInt(5)).collect(Collectors.toList());
            List<String> b = new ArrayList<>(a);
            for (int i = r.nextInt(4); i > 0; i--) {
                if (r.nextBoolean() || b.isEmpty()) {
                    b.add(r.nextInt(b.size() + 1), "N" + r.nextInt(3));
                }
                else {
                    b.remove(r.nextInt(b.size()));
                }
            }
            List<String> diff = LineDiff.of(String.join("\n", a), String.join("\n", b));
            List<String> left = new ArrayList<>(List.of(String.join("\n", a).split("\n", -1)));
            List<String> right = new ArrayList<>(List.of(String.join("\n", b).split("\n", -1)));
            for (int i = diff.size() - 1; i >= 0; i--) {
                String[] p = diff.get(i).split(" ", 3);
                if (p.length == 3 && p[1].equals("-")) {
                    assertThat(left.remove(Integer.parseInt(p[0]) - 1)).isEqualTo(p[2]);
                }
                if (p.length == 3 && p[1].equals("+")) {
                    assertThat(right.remove(Integer.parseInt(p[0]) - 1)).isEqualTo(p[2]);
                }
            }
            assertThat(left).isEqualTo(right);                                  // 去掉标出来的，剩下的完全一样
        }
    }
}
