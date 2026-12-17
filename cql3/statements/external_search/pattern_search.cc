/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "pattern_search.hh"

#include "cql3/column_identifier.hh"
#include "cql3/expr/expr-utils.hh"
#include "cql3/restrictions/statement_restrictions.hh"
#include "exceptions/exceptions.hh"
#include "index/pattern_index.hh"
#include "index/secondary_index_manager.hh"
#include "types/types.hh"
#include "utils/assert.hh"

#include <algorithm>


namespace cql3::statements::pattern_search {

namespace {

/// The index's columns as its option declares them, for messages.
sstring declared_order(const secondary_index::pattern_index::order& order) {
    sstring declared;
    for (const auto& column : order.columns) {
        declared += seastar::format("{}{} {}", declared.empty() ? "" : ", ", column.name, column.descending ? "DESC" : "ASC");
    }
    return declared;
}

} // anonymous namespace

std::optional<secondary_index::index> index_for(data_dictionary::database db, const schema_ptr& schema,
        const expr::expression& where_clause, const raw::select_statement::parameters& parameters) {
    auto indexes = db.find_column_family(schema).get_index_manager().list_indexes();
    for (const auto& factor : expr::boolean_factors(where_clause)) {
        const auto* binop = expr::as_if<expr::binary_operator>(&factor);
        const auto* lhs = binop && binop->op == expr::oper_t::LIKE ? expr::as_if<expr::unresolved_identifier>(&binop->lhs) : nullptr;
        if (!lhs) {
            continue;
        }
        auto column = lhs->ident->prepare_column_identifier(*schema)->text();
        std::vector<secondary_index::index> on_column;
        for (auto& index : indexes) {
            if (secondary_index::pattern_index::is_pattern_index_on_column(index.metadata(), column)) {
                on_column.push_back(index);
            }
        }
        if (on_column.empty()) {
            continue;
        }
        // Fitting indexes first, and of those an unordered one last: an index in table order
        // serves the same queries and pages them.
        auto rank = [&](const secondary_index::index& index) {
            auto order = secondary_index::pattern_index::order_of(index.metadata());
            if (!fit_ordering(*schema, parameters, order).mismatch.empty()) {
                return 2;
            }
            return order.what == secondary_index::pattern_index::order::kind::unordered ? 1 : 0;
        };
        return std::move(*std::ranges::min_element(on_column, {}, rank));
    }
    return std::nullopt;
}

ordering_fit fit_ordering(const schema& schema, const raw::select_statement::parameters& parameters,
        const secondary_index::pattern_index::order& order) {
    using kind = secondary_index::pattern_index::order::kind;
    const auto& orderings = parameters.orderings();
    if (order.what == kind::unordered) {
        if (orderings.empty()) {
            return {};
        }
        return {.mismatch = "Pattern search queries on an unordered index return rows in no order and cannot be ordered: order by "
                            "columns an index declares in its 'order_by' option"};
    }
    if (order.what != kind::columns) {
        if (orderings.empty()) {
            return {};
        }
        return {.mismatch = "Pattern search queries on an index without order_by return rows in the index's own order and cannot be "
                            "ordered: order by columns an index declares in its 'order_by' option"};
    }
    auto declared = declared_order(order);
    if (orderings.empty()) {
        return {.mismatch = seastar::format("Pattern search queries on an index ordered by {} need an ORDER BY on those columns, or the first of "
                                            "them: a LIKE without one is served only by a pattern index without order_by or an unordered one",
                        declared)};
    }
    if (orderings.size() > order.columns.size()) {
        return {.mismatch = seastar::format("Pattern search queries can only be ordered by the index's columns ({}), not by more", declared)};
    }
    ordering_fit fit;
    std::optional<bool> reversed;
    for (size_t i = 0; i < orderings.size(); ++i) {
        const auto& [raw_column, ordering] = orderings[i];
        if (!raw_column) {
            return {.mismatch = "Pattern search queries cannot be ordered by a scoring function"};
        }
        auto column = raw_column->prepare_column_identifier(schema);
        if (column->text() != order.columns[i].name) {
            return {.mismatch = seastar::format("Pattern search queries can only be ordered by the index's columns ({}), in that order, not by {}",
                            declared, column->to_string())};
        }
        const auto* direction = std::get_if<raw::select_statement::ordering>(&ordering);
        if (!direction) {
            return {.mismatch = "Pattern search queries can only be ordered ASC or DESC"};
        }
        const bool descending = *direction == raw::select_statement::ordering::descending;
        const bool flipped = descending != order.columns[i].descending;
        if (reversed && *reversed != flipped) {
            return {.mismatch = seastar::format(
                            "Pattern search queries must order by the index's columns in their declared directions ({}) or all reversed", declared)};
        }
        reversed = flipped;
        if (i == 0) {
            fit.first_descending = descending;
        }
    }
    return fit;
}

sstring query_pattern(const cql3::raw_value& value) {
    return value_cast<sstring>(utf8_type->deserialize(cql3::raw_value(value).to_bytes()));
}

} // namespace cql3::statements::pattern_search
