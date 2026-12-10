package ru.domnikov.stockmarket.recommendation.application;

import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import ru.domnikov.stockmarket.recommendation.domain.Recommendation;
import ru.domnikov.stockmarket.recommendation.domain.RecommendationSignal;

@Service
@RequiredArgsConstructor
public class RecommendationService {

    public Recommendation createHoldRecommendation() {
        return new Recommendation(
                RecommendationSignal.HOLD,
                0.0,
                0,
                "OK",
                "Strategy has no trading signal yet."
        );
    }
}