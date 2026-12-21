#include "duckpgq/parser/subpath_element.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/sql_identifier.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckpgq/parser/path_element.hpp"
#include "duckpgq/parser/path_reference.hpp"

namespace duckdb {

unique_ptr<PathReference> SubPath::Copy() {
	auto result = make_uniq<SubPath>(PGQPathReferenceType::SUBPATH);

	result->path_reference_type = path_reference_type;
	result->path_mode = path_mode;
	for (auto &path : path_list) {
		result->path_list.push_back(path->Copy());
	}
	if (where_clause) {
		result->where_clause = where_clause->Copy();
	}
	result->lower = lower;
	result->upper = upper;
	result->optional = optional;
	result->single_bind = single_bind;

	result->path_variable = path_variable;
	if (cost) {
		result->cost = cost->Copy();
	}

	return std::move(result);
}
bool SubPath::Equals(const PathReference *other_p) const {
	if (!PathReference::Equals(other_p)) {
		return false;
	}
	auto other = dynamic_cast<const SubPath *>(other_p);
	if (!other) {
		return false;
	}
	if (path_list.size() != other->path_list.size()) {
		return false;
	}

	for (idx_t i = 0; i < path_list.size(); i++) {
		if (!path_list[i]->Equals(other->path_list[i].get())) {
			return false;
		}
	}

	if (where_clause && other->where_clause.get()) {
		if (!ParsedExpression::Equals(where_clause, other->where_clause)) {
			return false;
		}
	}
	if ((where_clause && !other->where_clause.get()) || (!where_clause && other->where_clause.get())) {
		return false;
	}

	if (!ParsedExpression::Equals(cost, other->cost)) {
		return false;
	}

	if (path_mode != other->path_mode) {
		return false;
	}
	if (lower != other->lower) {
		return false;
	}
	if (upper != other->upper) {
		return false;
	}
	if (optional != other->optional) {
		return false;
	}
	if (single_bind != other->single_bind) {
		return false;
	}
	if (path_variable != other->path_variable) {
		return false;
	}
	return true;
}
void SubPath::Serialize(Serializer &serializer) const {
	serializer.WriteProperty(100, "path_mode", uint8_t(path_mode));
	serializer.WriteProperty(101, "path_list", path_list);
	serializer.WriteProperty(102, "single_bind", single_bind);
	serializer.WriteProperty(103, "lower", lower);
	serializer.WriteProperty(104, "upper", upper);
	serializer.WriteProperty(105, "where_clause", where_clause);
	serializer.WriteProperty(106, "path_variable", path_variable);
	serializer.WritePropertyWithDefault<bool>(107, "optional", optional, false);
	serializer.WritePropertyWithDefault(108, "cost", cost);
}

unique_ptr<PathReference> SubPath::Deserialize(Deserializer &deserializer) {
	auto result = make_uniq<SubPath>(PGQPathReferenceType::SUBPATH);
	uint8_t path_mode = uint8_t(PGQPathMode::NONE);
	deserializer.ReadProperty(100, "path_mode", path_mode);
	result->path_mode = PGQPathMode(path_mode);
	deserializer.ReadProperty(101, "path_list", result->path_list);
	deserializer.ReadProperty(102, "single_bind", result->single_bind);
	deserializer.ReadProperty(103, "lower", result->lower);
	deserializer.ReadProperty(104, "upper", result->upper);
	deserializer.ReadProperty(105, "where_clause", result->where_clause);
	deserializer.ReadProperty(106, "path_variable", result->path_variable);
	deserializer.ReadPropertyWithExplicitDefault<bool>(107, "optional", result->optional, false);
	deserializer.ReadPropertyWithDefault(108, "cost", result->cost);
	return std::move(result);
}
// The <path mode> keyword, empty when the path pattern has none.
static string PathModeToString(PGQPathMode path_mode) {
	switch (path_mode) {
	case PGQPathMode::WALK:
		return "WALK";
	case PGQPathMode::TRAIL:
		return "TRAIL";
	case PGQPathMode::SIMPLE:
		return "SIMPLE";
	case PGQPathMode::ACYCLIC:
		return "ACYCLIC";
	case PGQPathMode::NONE:
		return string();
	}
	throw InternalException("Unknown PGQPathMode found.");
}

// Whether [subpath] is an edge pattern that only its quantifier makes a subpath.
static bool IsBareQuantifiedEdge(const SubPath &subpath) {
	if (subpath.where_clause || subpath.cost || !subpath.path_variable.empty() ||
	    subpath.path_mode != PGQPathMode::NONE) {
		return false;
	}
	return subpath.path_list.size() == 1 &&
	       subpath.path_list[0]->path_reference_type == PGQPathReferenceType::PATH_ELEMENT &&
	       subpath.path_list[0]->Cast<PathElement>().match_type != PGQMatchType::MATCH_VERTEX;
}

// The quantifier of [subpath] in its shortest spelling, empty where {1,1} only stands for "not quantified".
static string QuantifierToString(const SubPath &subpath) {
	if (subpath.optional) {
		return "?";
	}
	auto lower = std::to_string(subpath.lower);
	if (subpath.upper == NumericLimits<int64_t>::Maximum()) {
		if (subpath.lower <= 1) {
			return subpath.lower == 0 ? "*" : "+";
		}
		return "{" + lower + ",}";
	}
	if (subpath.lower != subpath.upper) {
		return "{" + lower + "," + std::to_string(subpath.upper) + "}";
	}
	// -[e]->{1} is a subpath and -[e]-> is not, so the {1} is kept where nothing else says so.
	if (subpath.lower == 1 && !IsBareQuantifiedEdge(subpath)) {
		return string();
	}
	return "{" + lower + "}";
}

string SubPath::PathVariableToString() const {
	return path_variable.empty() ? string() : SQLIdentifier::ToString(path_variable) + " = ";
}

string SubPath::PatternToString() const {
	string result;
	if (path_mode != PGQPathMode::NONE) {
		result += PathModeToString(path_mode) + " ";
	}
	if (path_list.size() == 1 && path_list[0]->path_reference_type == PGQPathReferenceType::PATH_ELEMENT) {
		// An element pattern has its WHERE and COST inside its brackets, after the variable and the label.
		auto &element = path_list[0]->Cast<PathElement>();
		vector<string> filler;
		auto variable_and_label = element.FillerToString();
		if (!variable_and_label.empty()) {
			filler.push_back(std::move(variable_and_label));
		}
		if (where_clause) {
			filler.push_back("WHERE " + where_clause->ToString());
		}
		if (cost) {
			filler.push_back("COST " + cost->ToString());
		}
		result += element.ToStringWithFiller(StringUtil::Join(filler, " "));
	} else {
		for (auto &path_reference : path_list) {
			result += path_reference->ToString();
		}
	}
	return result + QuantifierToString(*this);
}

string SubPath::ToString() const {
	return PathVariableToString() + PatternToString();
}

} // namespace duckdb
